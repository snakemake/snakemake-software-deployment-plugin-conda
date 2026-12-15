import asyncio
import hashlib
import io
import json
import os
import shutil
import subprocess as sp
import tarfile
from pathlib import Path

import httpx
import pytest
from rattler import PackageRecord
from rattler.package import BuildString
from rattler.repo_data import RepoDataRecord
from snakemake_interface_common.exceptions import WorkflowError
from snakemake_interface_software_deployment_plugins import (
    EnvBase,
    EnvSpecBase,
    EnvSpecSourceFile,
)
from snakemake_interface_software_deployment_plugins.settings import (
    SoftwareDeploymentSettingsBase,
)
from snakemake_interface_software_deployment_plugins.tests import (
    ShellExecutable,
    TestSoftwareDeploymentBase,
)
from snakemake_software_deployment_plugin_container import Env as ContainerEnv
from snakemake_software_deployment_plugin_container import EnvSpec as ContainerEnvSpec
from snakemake_software_deployment_plugin_container import Runtime
from snakemake_software_deployment_plugin_container import Settings as ContainerSettings

from snakemake_software_deployment_plugin_conda import (
    Env,
    EnvSpec,
    validate_pinned_archive,
)

sp.run(["pixi", "run", "-e", "publish", "check-build"], check=True)
DIST_DIR = (Path(__file__).parent.parent / "dist").absolute()
os.environ["PIP_FIND_LINKS"] = DIST_DIR.as_posix()


# There can be multiple subclasses of SoftwareDeploymentProviderBase here.
# This way, you can implement multiple test scenarios.
# For each subclass, the test suite tests the environment activation and execution
# within, and, if applicable, environment deployment and archiving.
class Test(TestSoftwareDeploymentBase):
    __test__ = True  # activate automatic testing

    def get_contained_executable(self) -> str:
        # just provide something that is available inside of the container
        return "stress-ng"

    def get_env_spec(self) -> EnvSpecBase:
        return EnvSpec(
            envfile=EnvSpecSourceFile(Path(__file__).parent / "test_env.yaml")
        )

    def get_env_cls(self) -> type[EnvBase]:
        # Return the environment class that should be tested.
        return Env

    def get_settings_cls(self) -> type[SoftwareDeploymentSettingsBase] | None:
        # Return the settings class that should be used for this plugin.
        return None

    def get_settings(
        self,
    ) -> SoftwareDeploymentSettingsBase | None:
        # If your plugin has settings, return a valid settings object here.
        # Otherwise, return None.
        return None

    def get_test_cmd(self) -> str:
        # Return a test command that should be executed within the environment
        # with exit code 0 (i.e. without error).
        return "stress-ng --cpu 1 --timeout 1s"


class TestPostDeploy(Test):
    __test__ = True

    def get_env_spec(self) -> EnvSpecBase:
        return EnvSpec(
            envfile=EnvSpecSourceFile(
                Path(__file__).parent / "test_env_post_deploy.yaml"
            )
        )

    def get_test_cmd(self) -> str:
        # Return a test command that should be executed within the environment
        # with exit code 0 (i.e. without error).
        cmd = super().get_test_cmd()
        return f"{cmd} && test -e post_deploy_success.txt && rm post_deploy_success.txt"


class TestPinned(Test):
    __test__ = True

    def get_env_spec(self) -> EnvSpecBase:
        return EnvSpec(
            envfile=EnvSpecSourceFile(Path(__file__).parent / "test_env_pinned.yaml")
        )


class TestPypi(Test):
    __test__ = True

    def get_env_spec(self) -> EnvSpecBase:
        return EnvSpec(
            envfile=EnvSpecSourceFile(Path(__file__).parent / "test_env_pypi.yaml")
        )

    def get_test_cmd(self) -> str:
        # Return a test command that should be executed within the environment
        # with exit code 0 (i.e. without error).
        return "which python; python -c 'import humanfriendly'"


class TestWithinContainer(Test):
    __test__ = True
    # Do not use login shell here, we don't need an external conda but rather the udocker installed by pixi.
    shell_executable = ShellExecutable("bash", args=[], command_arg="-c")

    def get_within_cls(self) -> type[EnvBase] | None:
        return ContainerEnv

    def get_within_spec(self) -> EnvSpecBase | None:
        return ContainerEnvSpec("condaforge/miniforge3:26.1.0-0")

    def get_within_settings(self) -> SoftwareDeploymentSettingsBase | None:
        dist_dir = DIST_DIR.as_posix()
        return ContainerSettings(mountpoints=[f"{dist_dir}:{dist_dir}"])

    def get_envvars(self) -> set[str]:
        return {"PIP_FIND_LINKS"}


@pytest.mark.skipif(
    shutil.which("apptainer") is None, reason="apptainer is not available"
)
class TestWithinContainerApptainer(TestWithinContainer):
    """Reproduces the apptainer squashfuse FUSE hang.

    In contrast to the default udocker runtime, apptainer mounts SIF images (squashfs) via FUSE.
    Importing rattler (dependency of snakemake_software_deployment_plugin_conda)
      inside such a container (as done by `_run_method`, e.g. from `_platforms`)
      intermittently deadlocks or panics when reading files from the image,
    seems like there is a race in `squashfuse_ll`.

    related to https://github.com/snakemake/snakemake/pull/3339#issuecomment-5216168878
      and the test `test_singularity_conda`
    """

    __test__ = True

    def _get_env(self, tmp_path):
        # Reuse the base construction, then attach spec.within exactly like
        # snakemake.deployment.SoftwareDeploymentManager.get_env does.
        env = super()._get_env(tmp_path)
        within_spec = self.get_within_spec()
        assert within_spec is not None
        env.spec.within = within_spec
        return env

    def get_within_spec(self):
        return ContainerEnvSpec("condaforge/miniforge3:26.3.2-3")

    def get_within_settings(self):
        dist_dir = DIST_DIR.as_posix()
        return ContainerSettings(
            runtime=Runtime.APPTAINER, mountpoints=[f"{dist_dir}:{dist_dir}"]
        )


class TestPypiWithinContainer(TestPypi):
    __test__ = True
    # Do not use login shell here, we don't need an external conda but rather the udocker installed by pixi.
    shell_executable = ShellExecutable("bash", args=[], command_arg="-c")

    def get_within_cls(self) -> type[EnvBase] | None:
        return ContainerEnv

    def get_within_spec(self) -> EnvSpecBase | None:
        return ContainerEnvSpec("condaforge/miniforge3:26.1.0-0")

    def get_within_settings(self) -> SoftwareDeploymentSettingsBase | None:
        dist_dir = DIST_DIR.as_posix()
        return ContainerSettings(mountpoints=[f"{dist_dir}:{dist_dir}"])

    def get_envvars(self) -> set[str]:
        return {"PIP_FIND_LINKS"}


class TestNamed(Test):
    __test__ = os.environ.get("TEST_NAMED_ENV") == "1"

    def get_env_spec(self) -> EnvSpecBase:
        return EnvSpec(name="test-env")

    def get_test_cmd(self) -> str:
        # Return a test command that should be executed within the environment
        # with exit code 0 (i.e. without error).
        return "stress-ng --cpu 1 --timeout 1s"


class TestDirectory(Test):
    __test__ = os.environ.get("TEST_DIRECTORY_ENV") == "1"

    def get_env_spec(self) -> EnvSpecBase:
        return EnvSpec(directory=Path(os.environ["TEST_ENV_DIR"]))

    def get_test_cmd(self) -> str:
        # Return a test command that should be executed within the environment
        # with exit code 0 (i.e. without error).
        return "stress-ng --cpu 1 --timeout 1s"


def _repo_data_record() -> RepoDataRecord:
    file_name = "fixture-1.0-0.conda"
    return RepoDataRecord(
        PackageRecord(
            name="fixture",
            version="1.0",
            build=BuildString("0"),
            build_number=0,
            subdir="noarch",
        ),
        file_name=file_name,
        url=f"https://example.test/{file_name}",
        channel="https://example.test",
    )


@pytest.mark.parametrize("with_checksum", [False, True])
def test_pinned_packages_use_cached_archive_metadata(
    monkeypatch, tmp_path, with_checksum
):
    package_name = "fixture-1.0-py_0.tar.bz2"
    archive_path = tmp_path / package_name
    index = json.dumps(
        {
            "name": "fixture",
            "version": "1.0",
            "build": "py_0",
            "build_number": 0,
            "subdir": "noarch",
            "noarch": "python",
            "depends": ["python >=3.8"],
        }
    ).encode()
    with tarfile.open(archive_path, "w:bz2") as archive:
        entry = tarfile.TarInfo("info/index.json")
        entry.size = len(index)
        archive.addfile(entry, io.BytesIO(index))
    archive_bytes = archive_path.read_bytes()
    checksum = hashlib.md5(archive_bytes).hexdigest()
    url = f"https://example.test/noarch/{package_name}"
    pinned_url = f"{url}#{checksum}" if with_checksum else url
    pinfile = tmp_path / "source.pin.txt"
    pinfile.write_text(f"@EXPLICIT\n{pinned_url}\n")
    envs = [Test()._get_env(tmp_path) for _ in range(2)]
    for env in envs:
        env.spec.pinfile.cached = pinfile
    requests = []
    real_async_client = httpx.AsyncClient

    def client_factory(*, timeout):
        async def handler(request):
            requests.append(str(request.url))
            return httpx.Response(200, content=archive_bytes)

        return real_async_client(
            timeout=timeout, transport=httpx.MockTransport(handler)
        )

    monkeypatch.setattr(
        "snakemake_software_deployment_plugin_conda.httpx.AsyncClient", client_factory
    )

    async def run():
        assets = await asyncio.gather(*(env.get_cache_assets() for env in envs))
        assert [list(entries) for entries in assets] == [[package_name], [package_name]]
        assert requests == []
        await asyncio.gather(*(env.managed_cache_asset(package_name) for env in envs))
        records = await asyncio.gather(*(env._package_records() for env in envs))
        await envs[0].pin()
        return records

    records_by_env = asyncio.run(run())
    assert requests == [url, url]
    for records in records_by_env:
        assert len(records) == 1
        record = records[0]
        assert record.url == url
        assert record.file_name == package_name
        assert str(record.noarch) == 'NoArchType("python")'
        assert record.depends == ["python >=3.8"]
        assert record.md5 == (bytes.fromhex(checksum) if with_checksum else None)
    assert envs[0].pinfile.read_text() == f"@EXPLICIT\n{pinned_url}\n"


@pytest.mark.parametrize("source", ["distinct", "same", "symlink"])
def test_pin_preserves_existing_pinfile(tmp_path, source):
    env = Test()._get_env(tmp_path)
    contents = b"# existing header\r\n@EXPLICIT\r\nhttps://example.test/fixture-1.0-0.conda\r\n"
    pinfile = tmp_path / "source.pin.txt"
    if source == "same":
        pinfile = env.pinfile
    pinfile.write_bytes(contents)
    if source == "symlink":
        env.pinfile.symlink_to(pinfile)
    env.spec.pinfile.cached = pinfile

    asyncio.run(env.pin())

    assert env.pinfile.read_bytes() == contents


def test_pinned_deploy_rejects_wrong_checksum(tmp_path):
    package_name = "fixture-1.0-0.tar.bz2"
    env = Test()._get_env(tmp_path)
    pinfile = tmp_path / "source.pin.txt"
    pinfile.write_text(
        f"@EXPLICIT\nhttps://example.test/noarch/{package_name}#{'0' * 32}\n"
    )
    env.spec.pinfile.cached = pinfile
    index = json.dumps(
        {
            "name": "fixture",
            "version": "1.0",
            "build": "0",
            "build_number": 0,
            "subdir": "noarch",
            "depends": [],
        }
    ).encode()
    with tarfile.open(env.get_cache_asset_path(package_name), "w:bz2") as archive:
        entry = tarfile.TarInfo("info/index.json")
        entry.size = len(index)
        archive.addfile(entry, io.BytesIO(index))

    with pytest.raises(WorkflowError, match="md5 checksum mismatch"):
        asyncio.run(env.deploy())


def test_pinned_archive_prefers_sha256(tmp_path):
    archive = tmp_path / "package"
    archive.write_bytes(b"package")
    md5 = hashlib.md5(b"package").digest()
    sha256 = hashlib.sha256(b"package").digest()

    validate_pinned_archive(archive, b"wrong", sha256)
    with pytest.raises(WorkflowError, match="sha256 checksum mismatch"):
        validate_pinned_archive(archive, md5, b"wrong")


def test_pinned_archive_uses_md5_when_sha256_missing(tmp_path):
    archive = tmp_path / "package"
    archive.write_bytes(b"package")
    validate_pinned_archive(archive, hashlib.md5(b"package").digest(), None)
    with pytest.raises(WorkflowError, match="md5 checksum mismatch"):
        validate_pinned_archive(archive, b"wrong", None)
    validate_pinned_archive(archive, None, None)


def test_cache_asset_streams_slow_package_transfers(monkeypatch, tmp_path):
    observed = {}
    target = tmp_path / "asset"
    real_async_client = httpx.AsyncClient

    class ProbeStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            observed["target_exists_when_stream_starts"] = target.exists()
            yield b"package-bytes"

    async def handler(request):
        observed["method"] = request.method
        observed["url"] = str(request.url)
        return httpx.Response(200, stream=ProbeStream())

    def client_factory(*, timeout):
        observed["timeout"] = timeout
        return real_async_client(
            timeout=timeout,
            transport=httpx.MockTransport(handler),
        )

    monkeypatch.setattr(
        "snakemake_software_deployment_plugin_conda.httpx.AsyncClient", client_factory
    )
    env = Test()._get_env(tmp_path)
    record = _repo_data_record()
    env._cache_assets = {record.file_name: record.url}

    asyncio.run(env.cache_asset(record.file_name, target))

    assert observed == {
        "method": "GET",
        "target_exists_when_stream_starts": True,
        "timeout": 60.0,
        "url": record.url,
    }
    assert target.read_bytes() == b"package-bytes"


def test_httpx_client_supports_socks_proxy():
    async def construct_and_close_client():
        async with httpx.AsyncClient(proxy="socks5://127.0.0.1:9"):
            pass

    asyncio.run(construct_and_close_client())


def test_deploy_copies_cached_assets_on_supported_python(monkeypatch, tmp_path):
    env = Test()._get_env(tmp_path)
    record = _repo_data_record()
    asset = record.file_name
    env._package_records_cache = [record]
    env._cache_assets = {asset: record.url}
    cache_path = env.get_cache_asset_path(asset)
    cache_path.write_bytes(b"cached-package")
    install_call = {}

    async def fake_install(*, records, target_prefix, cache_dir, show_progress):
        install_call.update(
            records=records,
            target_prefix=target_prefix,
            cache_dir=cache_dir,
            show_progress=show_progress,
            package=(cache_dir / asset).read_bytes(),
        )

    monkeypatch.setattr(
        "snakemake_software_deployment_plugin_conda.install", fake_install
    )

    asyncio.run(env.deploy())

    cache_dir = install_call.pop("cache_dir")
    assert install_call == {
        "records": [record],
        "target_prefix": env.deployment_path,
        "show_progress": False,
        "package": b"cached-package",
    }
    assert cache_dir.parent == env.deployment_prefix / "staged_packages"
    assert cache_path.read_bytes() == b"cached-package"
    assert not cache_dir.exists()


def test_concurrent_deployments_keep_staged_packages_until_install_finishes(
    monkeypatch, tmp_path
):
    envs = [Test()._get_env(tmp_path) for _ in range(2)]
    record = _repo_data_record()
    asset = record.file_name
    for env in envs:
        env._package_records_cache = [record]
        env._cache_assets = {asset: record.url}
        env.get_cache_asset_path(asset).write_bytes(b"cached-package")

    cache_dirs = []

    async def run():
        both_started = asyncio.Event()
        first_finished = asyncio.Event()

        async def fake_install(*, records, target_prefix, cache_dir, show_progress):
            cache_dirs.append(cache_dir)
            if len(cache_dirs) == 1:
                await both_started.wait()
            else:
                both_started.set()
                await first_finished.wait()
            assert (cache_dir / asset).read_bytes() == b"cached-package"

        monkeypatch.setattr(
            "snakemake_software_deployment_plugin_conda.install", fake_install
        )

        async def first_deployment():
            try:
                await envs[0].deploy()
            finally:
                first_finished.set()

        await asyncio.gather(first_deployment(), envs[1].deploy())

    asyncio.run(run())
    assert len(set(cache_dirs)) == 2
    assert all(not cache_dir.exists() for cache_dir in cache_dirs)


@pytest.mark.parametrize("fail_during", ["copy", "install"])
def test_deploy_cleans_staging_directory_on_failure(monkeypatch, tmp_path, fail_during):
    env = Test()._get_env(tmp_path)
    record = _repo_data_record()
    env._package_records_cache = [record]
    env._cache_assets = {record.file_name: record.url}
    if fail_during == "install":
        env.get_cache_asset_path(record.file_name).write_bytes(b"cached-package")

    async def fake_install(**kwargs):
        raise RuntimeError("installation failed")

    monkeypatch.setattr(
        "snakemake_software_deployment_plugin_conda.install", fake_install
    )
    with pytest.raises(FileNotFoundError if fail_during == "copy" else RuntimeError):
        asyncio.run(env.deploy())

    assert not list((env.deployment_prefix / "staged_packages").iterdir())
