from dataclasses import replace

from yamloom import (
    Environment,
    Events,
    Job,
    Permissions,
    PullRequestEvent,
    PushEvent,
    Workflow,
    WorkflowDispatchEvent,
    script,
    sync,
)
from yamloom.actions.github.artifacts import DownloadArtifact
from yamloom.actions.github.release import ReleasePlease
from yamloom.actions.github.scm import Checkout
from yamloom.actions.toolchains.python import SetupUV
from yamloom.actions.toolchains.rust import SetupRust
from yamloom.expressions import context
from yamloom.workflows import DEFAULT_MATURIN_PLATFORMS, MaturinBuildSuite

release_tag_prefix = 'gluex-rs-v'
publish_condition = (context.github.event_name == 'push') & context.github.ref.startswith(
    f'refs/tags/{release_tag_prefix}'
)
build_condition = publish_condition | (context.github.event_name == 'workflow_dispatch')

wheel_platforms = tuple(
    replace(
        platform,
        targets=tuple(
            replace(target, runner='ubuntu-24.04-arm')
            if platform.key == 'linux' and target.target == 'aarch64'
            else target
            for target in platform.targets
            if target.target != 's390x'
        ),
    )
    for platform in DEFAULT_MATURIN_PLATFORMS
)

build_jobs = MaturinBuildSuite(
    python_profile='all',
    needs=['build-test-check', 'test-moments'],
    condition=build_condition,
    sccache=~context.github.ref.startswith('refs/tags/'),
    minimum_python='3.11',
    args=('--release', '--out', 'dist', '--generate-stubs'),
    manifest_path='Cargo.toml',
    platforms=wheel_platforms,
    # The armv7 and ppc64le manylinux2014 cross images have GCC 4.8.
    # Compile C dependencies such as libdeflate with the bundled Clang
    # against the same sysroot, keeping the original glibc baseline.
    maturin_options=lambda platform: (
        {
            'before_script_linux': (
                'if [[ -n "${TARGET_SYSROOT:-}" ]]; then\n'
                '    export "CC_${CARGO_BUILD_TARGET//-/_}=clang --target=$CARGO_BUILD_TARGET --sysroot=$TARGET_SYSROOT"\n'
                'fi'
            )
        }
        if platform.compatibility == '2014'
        else {}
    ),
).jobs()

release_workflow = Workflow(
    name='Build and Release (Python)',
    on=Events(
        push=PushEvent(branches=['main'], tags=[f'{release_tag_prefix}*']),
        pull_request=PullRequestEvent(),
        workflow_dispatch=WorkflowDispatchEvent(),
    ),
    jobs={
        'build-test-check': Job(
            runs_on='ubuntu-latest',
            steps=[
                Checkout(),
                SetupRust(components=['clippy']),
                SetupUV(python_version='3.11'),
                script('cargo clippy --all-targets --all-features -- -D warnings'),
                script('cargo test'),
                script('cargo check --all-targets --features python'),
                script(
                    'uv venv',
                    '. .venv/bin/activate',
                    'echo PATH=$PATH >> $GITHUB_ENV',
                    'uvx maturin develop --uv --generate-stubs --extras plots,tests',
                ),
                script('uvx ruff@0.17.6 check .yamloom.py python src/python'),
                script('uvx ty@1.2.0 check python/tests'),
                script('uv run --no-sync pytest python/tests'),
            ],
        ),
        'test-moments': Job(
            name='Angular moments / Python 3.12',
            runs_on='ubuntu-latest',
            steps=[
                Checkout(),
                SetupRust(),
                SetupUV(python_version='3.12'),
                script(
                    'uv venv',
                    '. .venv/bin/activate',
                    'uvx maturin develop --uv --extras moments,tests',
                    'python -c "import momentous"',
                    'python -m pytest python/tests/test_moments.py',
                ),
            ],
        ),
        **build_jobs,
        'release_python': Job(
            name='Release (Python)',
            runs_on='ubuntu-22.04',
            steps=[
                Checkout(),
                DownloadArtifact(),
                SetupUV(),
                script(
                    'uv publish --trusted-publishing always wheels-*/*',
                    permissions=Permissions(id_token='write', contents='write'),  # noqa: S106
                ),
            ],
            condition=publish_condition,
            needs=list(build_jobs.keys()),
            environment=Environment('pypi'),
        ),
        'release_rust': Job(
            name='Release (Rust)',
            runs_on='ubuntu-22.04',
            steps=[
                Checkout(),
                SetupRust(),
                script(f'cargo publish --token {context.secrets.CARGO_REGISTRY_TOKEN}'),
            ],
            condition=publish_condition,
            needs=list(build_jobs.keys()),
        ),
    },
)

release_please_workflow = Workflow(
    name='Release Please',
    on=Events(
        push=PushEvent(
            branches=['main'],
        ),
    ),
    jobs={
        'release-please': Job(
            steps=[
                ReleasePlease(
                    token=context.secrets.RELEASE_PLEASE,
                    id='release',
                ),
            ],
            runs_on='ubuntu-latest',
        )
    },
)

if __name__ == '__main__':
    sync(
        {
            'maturin_gluex_rs.yml': release_workflow,
            'release-please.yml': release_please_workflow,
        }
    )
