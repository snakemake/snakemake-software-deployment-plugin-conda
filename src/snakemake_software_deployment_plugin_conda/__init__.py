import asyncio
import copy
import hashlib
import importlib.metadata
import inspect
import json
import os
import pickle
import shlex
import shutil
import subprocess
import subprocess as sp
import sys
import tempfile
from collections.abc import Iterable
from dataclasses import dataclass
from itertools import chain
from pathlib import Path
from typing import Any
from urllib.parse import urldefrag, urlsplit

import aiofiles
import httpx
import yaml
from rattler import VirtualPackage, install, solve
from rattler.match_spec import MatchSpec
from rattler.platform import Platform
from rattler.repo_data import RepoDataRecord
from rattler.shell import ActivationVariables, Shell, activate
from snakemake_interface_common.exceptions import WorkflowError
from snakemake_interface_software_deployment_plugins import (
    CacheableEnvBase,
    DeployableEnvBase,
    EnvBase,
    EnvSpecBase,
    EnvSpecSourceFile,
    PinnableEnvBase,
    SoftwareReport,
)
from snakemake_interface_software_deployment_plugins.settings import (
    CommonSettings,
)

from snakemake_software_deployment_plugin_conda.pinfiles import (
    get_urls_from_conda_pinfile,
)

__version__ = importlib.metadata.version("snakemake-software-deployment-plugin-conda")


PINFILE_SUFFIX = f".{Platform.current()}.pin.txt"
POST_DEPLOY_SUFFIX: str = ".post-deploy.sh"


common_settings = CommonSettings(
    provides="conda",
)


@dataclass(eq=False)
class EnvSpec(EnvSpecBase):
    envfile: EnvSpecSourceFile | None = None
    directory: Path | None = None
    name: str | None = None
    pinfile: EnvSpecSourceFile | None = None
    post_deploy_script: EnvSpecSourceFile | None = None

    def __post_init__(self):
        if sum(x is not None for x in (self.envfile, self.name, self.directory)) != 1:
            raise WorkflowError(
                "Exactly one of envfile, name, or directory must be set."
            )

        if self.envfile is not None:
            if self.pinfile is None:
                self.pinfile = self.envfile.replace_suffix(
                    [".yaml", ".yml"], PINFILE_SUFFIX
                )
            self.post_deploy_script = self.envfile.replace_suffix(
                [".yaml", ".yml"], POST_DEPLOY_SUFFIX
            )

    @classmethod
    def identity_attributes(cls) -> Iterable[str]:
        # attributes that uniquely identify the environment spec
        yield "envfile"
        yield "name"
        yield "directory"

    @classmethod
    def source_path_attributes(cls) -> Iterable[str]:
        # attributes that represent paths
        yield "envfile"
        yield "pinfile"
        yield "post_deploy_script"

    def __str__(self) -> str:
        if self.envfile is not None:
            return str(self.envfile.path_or_uri)
        elif self.directory is not None:
            return str(self.directory)
        else:
            assert self.name is not None
            return self.name


class Env(PinnableEnvBase, CacheableEnvBase, DeployableEnvBase, EnvBase):
    spec: EnvSpec

    # For compatibility with future changes, you should not overwrite the __init__
    # method. Instead, use __post_init__ to set additional attributes and initialize
    # futher stuff.

    def __post_init__(self):
        self._package_records_cache: list[RepoDataRecord] | None = None
        self._envfile_content = None
        self._cache_assets = None
        self._containerized_path = None

    @property
    def containerized_path(self) -> Path | None:
        return self._containerized_path

    @containerized_path.setter
    def containerized_path(self, value: Path | None) -> None:
        self._containerized_path = value
        self.clear_hashes()

    def is_cacheable(self) -> bool:
        return self.spec.envfile is not None and self.containerized_path is None

    def is_pinnable(self) -> bool:
        return self.spec.envfile is not None and self.containerized_path is None

    def is_deployable(self) -> bool:
        return self.spec.envfile is not None and self.containerized_path is None

    @property
    def rattler_shell(self) -> Shell:
        shell_executable = self.shell_executable.name

        if shell_executable in ("bash", "dash", "sh", "ksh", "brush"):
            return Shell.bash
        elif shell_executable == "zsh":
            return Shell.zsh
        elif shell_executable == "xonsh":
            return Shell.xonsh
        elif shell_executable == "fish":
            return Shell.fish
        else:
            raise WorkflowError(
                "Unsupported shell executable for "
                f"snakemake-software-deployment-plugin-conda: {shell_executable}"
            )

    @EnvBase.once
    def conda_env_directories(self) -> list[Path]:
        errors = {}
        success = False
        dirs = []
        for client in ("micromamba", "conda", "mamba"):
            try:
                output = self.run_cmd(
                    f"{client} info --json",
                    stderr=sp.STDOUT,
                    stdout=sp.PIPE,
                    check=True,
                )
            except sp.CalledProcessError as e:
                errors[client] = f"Failed to run {client}: {e}"
                continue
            try:
                info = json.loads(output.stdout)
            except json.JSONDecodeError as e:
                errors[client] = f"Failed to parse {client} info output: {e}"
                continue

            env_dirs = info.get("envs directories", info.get("envs_dirs", []))
            if not isinstance(env_dirs, list):
                errors[client] = (
                    f"Expected environment dirs to be a list, got {type(env_dirs)}."
                )
                continue
            success = True
            dirs.extend(Path(d) for d in env_dirs)
        if errors and not success:
            raise WorkflowError(
                "Could not determine conda environment directories. Tried the following clients:\n"
                + "\n".join(f"{client}: {error}" for client, error in errors.items())
            )
        return dirs

    def env_prefix(self) -> Path:
        if self.spec.envfile is not None:
            return self.deployment_path
        elif self.spec.directory is not None:
            return self.spec.directory
        else:
            assert self.spec.name is not None
            candidates = {
                env_dir / self.spec.name
                for env_dir in self.conda_env_directories()
                if (env_dir / self.spec.name).is_dir()
            }
            if len(candidates) == 1:
                return next(iter(candidates))
            elif len(candidates) > 1:
                raise WorkflowError(
                    f"Multiple environments found with name {self.spec.name}: "
                    f"{', '.join(map(str, candidates))}"
                )
            else:
                raise WorkflowError(f"Could not find environment {self.spec.name}")

    @property
    def envfile_content(self) -> dict[str, list]:
        if self._envfile_content is None:
            assert self.spec.envfile is not None
            assert self.spec.envfile.cached is not None
            try:
                with open(self.spec.envfile.cached, "r") as f:
                    self._envfile_content = yaml.load(f, Loader=yaml.SafeLoader)
            except (OSError, yaml.YAMLError) as e:
                raise WorkflowError(
                    f"Could not read envfile {self.spec.envfile.path_or_uri}",
                    e,
                ) from e
        return self._envfile_content

    def decorate_shellcmd(self, cmd: str) -> str:
        # Decorate given shell command such that it runs within the environment.

        # Pass an absolute path to the environment prefix.
        # This is important to ensure that processes within the environment that
        # change the working directory can still properly resolve the PATH.
        act_obj = activate(
            prefix=self.env_prefix().absolute(),
            activation_variables=ActivationVariables(None, sys.path),
            shell=self.rattler_shell,
        )
        act = act_obj.script.strip().replace("\n", "; ")
        return f"{act}; {cmd}"

    def contains_executable(self, executable: str) -> bool:
        return (self.env_prefix() / "bin" / executable).exists()

    def hash_include_within(self) -> bool:
        return self.containerized_path is None

    def record_hash(self, hash_object) -> None:
        if self.spec.envfile is not None:
            # TODO add deploy script content (and support deploy script in general!)
            # TODO add pinfile content
            hash_object.update(
                json.dumps(self.envfile_content, sort_keys=True).encode()
            )
            for requirement_file in self.requirement_files():
                content = requirement_file.read_bytes()
                hash_object.update(len(content).to_bytes(8, byteorder="big"))
                hash_object.update(content)
            for aux_file in (
                self.spec.post_deploy_script.cached,
                self.spec.pinfile.cached,
            ):
                if aux_file.exists():
                    with open(aux_file, "rb") as content:
                        hash_object.update(content.read())
        elif self.spec.directory is not None:
            hash_object.update(str(self.spec.directory).encode())
        else:
            assert self.spec.name is not None
            hash_object.update(self.spec.name.encode())

    def report_software(self) -> Iterable[SoftwareReport]:
        # Report the software contained in the environment. This should be a list of
        # snakemake_interface_software_deployment_plugins.SoftwareReport data class.
        # Use SoftwareReport.is_secondary = True if the software is just some
        # less important technical dependency. This allows Snakemake's report to
        # hide those for clarity. In case of containers, it is also valid to
        # return the container URI as a "software".
        # Return an empty list if no software can be reported.
        assert isinstance(self.spec, EnvSpec)
        if self.spec.envfile is not None:

            def entry_to_report(entry):
                entry = MatchSpec(entry)
                assert entry.name is not None
                return SoftwareReport(
                    name=entry.name.normalized,
                    version=entry.version,
                )

            pypi_specs = (
                spec
                for spec in self.pypi_specs
                if self.requirement_file_from_spec(spec) is None
            )
            return list(map(entry_to_report, chain(self.conda_specs, pypi_specs)))
        else:
            # TODD dynamically obtain software list from the deployed environment
            return ()

    @property
    def conda_specs(self) -> list[str]:
        return [
            spec
            for spec in self.envfile_content["dependencies"]
            if not isinstance(spec, dict)
        ]

    @property
    def pypi_specs(self) -> list[str]:
        for spec in self.envfile_content["dependencies"]:
            if isinstance(spec, dict):
                pypi_specs = spec["pip"]
                if not isinstance(pypi_specs, list):
                    raise WorkflowError("pypi/pip dependencies must be a list")
                return spec["pip"]
        return []

    @staticmethod
    def requirement_file_from_spec(spec: str) -> str | None:
        spec = spec.strip()
        if spec.startswith("--requirement="):
            return spec.removeprefix("--requirement=").strip()
        if spec.startswith("--requirement "):
            return spec.removeprefix("--requirement ").strip()
        if spec.startswith("-r "):
            return spec.removeprefix("-r ").strip()
        if len(spec) > 2 and spec.startswith("-r"):
            return spec[2:].strip()
        return None

    def requirement_files(self) -> list[Path]:
        assert self.spec.envfile is not None
        envfile = Path(self.spec.envfile.path_or_uri)
        if not envfile.is_file():
            raise WorkflowError(
                "Pip requirements files are only supported for local environment "
                f"files: {self.spec.envfile.path_or_uri}"
            )

        files = []
        visited = set()

        def visit(requirement_file: Path) -> None:
            requirement_file = requirement_file.resolve()
            if requirement_file in visited:
                return
            visited.add(requirement_file)
            try:
                content = requirement_file.read_text()
            except OSError as e:
                raise WorkflowError(
                    f"Could not read pip requirements file {requirement_file}", e
                ) from e

            files.append(requirement_file)
            for line in content.splitlines():
                nested_requirement = self.requirement_file_from_spec(line)
                if nested_requirement is not None:
                    visit(requirement_file.parent / nested_requirement)

        for spec in self.pypi_specs:
            requirement = self.requirement_file_from_spec(spec)
            if requirement is not None:
                visit(envfile.parent / requirement)

        return files

    def pypi_install_args(self) -> list[str]:
        assert self.spec.envfile is not None
        envfile = Path(self.spec.envfile.path_or_uri)
        if not envfile.is_file() and any(
            self.requirement_file_from_spec(spec) is not None
            for spec in self.pypi_specs
        ):
            raise WorkflowError(
                "Pip requirements files are only supported for local environment "
                f"files: {self.spec.envfile.path_or_uri}"
            )

        args = []
        for spec in self.pypi_specs:
            requirement = self.requirement_file_from_spec(spec)
            if requirement is None:
                args.append(spec.replace(" ", ""))
            else:
                args.extend(
                    ["--requirement", str((envfile.parent / requirement).resolve())]
                )
        return args

    def _platforms(self) -> list[Platform]:
        if self.within is not None:
            return [
                Platform(name)
                for name in self._run_method(
                    "_platforms", mod_pattern="list(map(str, {value}))"
                )
            ]

        return [Platform.current(), Platform("noarch")]

    def channels(self, platforms: list[Platform]) -> list[str]:
        is_win = any(p.is_windows for p in platforms)
        channels = self.envfile_content.get("channels", [])
        try:
            defaults_idx = channels.index("defaults")
            channels.remove("defaults")
            channels.insert(defaults_idx, "main")
            channels.insert(defaults_idx + 1, "r")
            # also insert msys2 if on windows platform
            if is_win:
                channels.insert(defaults_idx + 2, "msys2")
        except ValueError:
            pass
        return channels

    def _existing_pinfile(self) -> Path | None:
        assert self.spec.pinfile is not None
        assert self.spec.pinfile.cached is not None
        pinfile = (
            self.spec.pinfile.cached
            if self.spec.pinfile.cached.exists()
            else self.pinfile
        )
        return pinfile if pinfile.exists() else None

    async def _package_records(self) -> list[RepoDataRecord]:
        if self._package_records_cache is None:
            assert isinstance(self.spec, EnvSpec)
            assert self.spec.envfile is not None

            pinfile = self._existing_pinfile()
            if pinfile is not None:
                records = []
                for url in get_urls_from_conda_pinfile(pinfile):
                    spec = MatchSpec.from_url(url)
                    archive_url, _ = urldefrag(url)
                    asset = url_to_asset_name(url)
                    archive = self.get_cache_asset_path(asset)
                    await asyncio.to_thread(
                        validate_pinned_archive, archive, spec.md5, spec.sha256
                    )
                    record = await RepoDataRecord.from_package_archive(archive)
                    record.url = archive_url
                    record.md5 = spec.md5
                    record.sha256 = spec.sha256
                    records.append(record)
                self._package_records_cache = records
            else:
                platforms = self._platforms()
                self._package_records_cache = list(
                    await solve(
                        sources=self.channels(platforms),
                        # The specs to solve for
                        specs=self.conda_specs,
                        # Virtual packages define the specifications of the environment
                        virtual_packages=VirtualPackage.detect(),
                        platforms=platforms,
                    )
                )
        return self._package_records_cache

    @classmethod
    def pinfile_extension(cls) -> str:
        return PINFILE_SUFFIX

    async def pin(self) -> None:
        pinfile = self._existing_pinfile()
        if pinfile is not None:
            if not self.pinfile.exists() or not pinfile.samefile(self.pinfile):
                await asyncio.to_thread(shutil.copyfile, pinfile, self.pinfile)
            return

        records = await self._package_records()
        async with aiofiles.open(self.pinfile, "w") as f:
            await f.write("@EXPLICIT\n")
            for record in records:
                await f.write(f"{record.url}\n")

    async def get_cache_assets(self) -> Iterable[str]:
        if self._cache_assets is None:
            pinfile = self._existing_pinfile()
            if pinfile is not None:
                urls = list(get_urls_from_conda_pinfile(pinfile))
                self._cache_assets = {
                    url_to_asset_name(url): urldefrag(url)[0] for url in urls
                }
            else:
                self._cache_assets = {
                    record_to_asset_name(record): record.url
                    for record in await self._package_records()
                }
        return self._cache_assets.keys()

    async def cache_asset(self, asset: str, to_path: Path) -> None:
        assert self._cache_assets is not None, (
            "bug: get_cache_assets must be called before cache_asset"
        )
        url = self._cache_assets[asset]

        # Conda packages can be large and may legitimately take longer than
        # HTTPX's five-second default between response chunks. Match Conda's
        # conventional remote-read timeout while retaining a finite failure
        # bound for stalled transfers.
        async with (
            httpx.AsyncClient(timeout=60.0) as http_client,
            http_client.stream("GET", url) as response,
        ):
            response.raise_for_status()
            async with aiofiles.open(to_path, "wb") as f:
                async for chunk in response.aiter_bytes(chunk_size=1024):
                    await f.write(chunk)

    def _run_method(
        self, name: str, *args: Any, mod_pattern: str | None = None, **kwargs: Any
    ) -> Any:
        assert self.within is not None
        # invoke this within the given environment
        # pickle the object into a string

        # ensure that deployment_hash is calculated and cached such that
        # the same hash is used inside of the "within" environment
        self.deployment_hash()

        # create a copy of the environment
        self_copy = copy.copy(self)
        # Unset within such that really only this env is instantiated within.
        # The hash will remain unchanged, as it is already computed and cached.
        self_copy.within = None
        self_copy.fallback = None
        # Drop spec.within as well, it cannot be pickled and is not needed inside
        #  of the "within" environment.
        if self_copy.spec is not None:
            self_copy.spec = copy.copy(self_copy.spec)
            self_copy.spec.within = None
            self_copy.spec.fallback = None
        # Unset _package_records_cache since it cannot be pickled.
        self_copy._package_records_cache = None
        self_copy._cache_assets = None
        assert self_copy._managed_deployment_hash_store is not None

        # pickle the environment object for reuse inside of the "within" environment
        pickled = pickle.dumps(self_copy)
        fmt_args = ",".join(map(repr, args))
        if kwargs:
            fmt_args += "," + ",".join(f"{kw}={arg!r}" for kw, arg in kwargs.items())

        run_code = f"env.{name}({fmt_args})"
        if inspect.iscoroutinefunction(getattr(self, name)):
            run_code = f"asyncio.run({run_code})"

        if mod_pattern is not None:
            run_code = mod_pattern.format(value=run_code)

        _, outfile = tempfile.mkstemp(suffix=f".{name}.pickle", dir=self.tempdir)

        py_code = (
            "import snakemake_software_deployment_plugin_conda, pickle, sys, asyncio; "
            "env = pickle.load(sys.stdin.buffer); "
            f"outfile = open({outfile!r}, 'wb'); "
            f"output = {run_code}; "
            f"pickle.dump(output, outfile); "
            "outfile.close()"
        )

        # Ensure that this plugin is installed on-the-fly in the "within" environment.
        # This assumes that pip is present, which is the case for conda containers,
        # such that it this approach is backwards compatible even though the plugin
        # uses rattler instead of the conda package manager.
        cmd = (
            "(which pip >&2 || (echo 'ERROR: pip command not found, "
            "but must be present to use snakemake-software-deployment-plugin-conda "
            "within another environment' >&2 && exit 1)) && "
            f"pip install snakemake-software-deployment-plugin-conda=={__version__} >&2 && "
            f"python -c {shlex.quote(py_code)}"
        )
        try:
            # run the requested method on the pickled object inside of the "within" environment
            self.run_cmd(
                cmd,
                check=True,
                input=pickled,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            with open(outfile, "rb") as out:
                return pickle.load(out)
        except subprocess.CalledProcessError as e:
            raise WorkflowError(
                f"Failed to deploy within parent environment {self.within.spec}: {e.stderr.decode()}"
            ) from e
        finally:
            if os.path.exists(outfile):
                os.remove(outfile)

    async def deploy(self) -> None:
        # Remove method if not deployable!
        # Deploy the environment to self.deployment_path, using self.spec
        # (the EnvSpec object).

        # When issuing shell commands, the environment should use
        # self.run_cmd(cmd: str) -> subprocess.CompletedProcess in order to ensure that
        # it runs within eventual parent environments (e.g. a container or an env
        # module).
        assert self.spec.envfile is not None

        assert self.is_cacheable()
        assets = await self.get_cache_assets()
        records = await self._package_records()
        staged_path = self.deployment_prefix / "staged_packages"
        staged_path.mkdir(parents=True, exist_ok=True)
        for asset in assets:
            # copy race condition free
            fd, tmp_stage_path = tempfile.mkstemp(
                prefix=asset, suffix=".part", dir=staged_path
            )
            os.close(fd)
            # pathlib.Path.copy was added in Python 3.14, while this plugin
            # supports Python 3.11 and newer.
            shutil.copyfile(self.get_cache_asset_path(asset), tmp_stage_path)
            os.replace(tmp_stage_path, staged_path / asset)

        try:
            await install(
                records=records,
                target_prefix=self.deployment_path,
                cache_dir=staged_path,
                show_progress=False,
            )
        finally:
            for asset in assets:
                # the package archives can be removed now, since their unpacked
                # counterparts are all present
                (staged_path / asset).unlink()

        pypi_install_args = self.pypi_install_args()
        if pypi_install_args:
            self._deploy_pypi_specs(pypi_install_args)

        if self.spec.post_deploy_script.cached.exists():
            # run post deploy script with activated env
            try:
                self.run_cmd(
                    self.decorate_shellcmd(f"sh {self.spec.post_deploy_script.cached}"),
                    check=True,
                    stdout=sp.PIPE,
                    stderr=sp.STDOUT,
                )
            except sp.CalledProcessError as e:
                raise WorkflowError(
                    "Failed to run post-deploy script "
                    f"{self.spec.post_deploy_script.path_or_uri}: {e.stdout.decode()}"
                )

    def _deploy_pypi_specs(self, pypi_specs: list[str]) -> None:
        if self.within is not None:
            return self._run_method("_deploy_pypi_specs", pypi_specs)

        def raise_python_error(errmsg: str):
            raise WorkflowError(
                f"No working python found in the given environment {self.spec}. "
                "Unable to install additional pypi packages. Please add python as "
                f"a conda package to the environment. {errmsg}"
            )

        python_path = self.deployment_path / "bin" / "python"
        if not python_path.exists():
            raise_python_error(
                f"No python found under {self.deployment_path}. If your environment contains pypi packages, please add python to the non-pypi packages list."
            )

        try:
            sp.run(
                [
                    "uv",
                    "pip",
                    "install",
                    "--prefix",
                    str(self.deployment_path),
                    "--python",
                    python_path,
                    *pypi_specs,
                ],
                check=True,
                capture_output=True,
            )
        except sp.CalledProcessError as e:
            raise WorkflowError(f"Failed to install pypi packages: {e.stderr}", e)

    def is_deployment_path_portable(self) -> bool:
        # Deployment isn't portable because RPATHs are hardcoded as absolute paths by
        # rattler. The only exception is if the env is inside a snakemake
        # containerization container (there, the path is fixed and cannot be moved
        # around).
        return self.containerized_path is not None

    @property
    def deployment_path(self) -> Path:
        return self.containerized_path or super().deployment_path

    def remove(self) -> None:
        # Remove method if not deployable!
        # Remove the deployed environment from self.deployment_path and perform
        # any additional cleanup.
        assert self.spec.envfile is not None
        shutil.rmtree(self.deployment_path)


def url_to_asset_name(url: str) -> str:
    return urlsplit(url).path.rsplit("/", 1)[-1]


def record_to_asset_name(record: RepoDataRecord) -> str:
    return record.url.split("/")[-1]


def validate_pinned_archive(
    archive: Path, md5: bytes | None, sha256: bytes | None
) -> None:
    if sha256 is not None:
        algorithm, expected = "sha256", sha256
    elif md5 is not None:
        algorithm, expected = "md5", md5
    else:
        return

    with archive.open("rb") as f:
        actual = hashlib.file_digest(f, algorithm).digest()
    if actual != expected:
        raise WorkflowError(
            f"{algorithm} checksum mismatch for cached package {archive}"
        )
