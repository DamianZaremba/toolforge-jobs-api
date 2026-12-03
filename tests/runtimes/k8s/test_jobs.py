from collections.abc import Callable
from copy import deepcopy
from pathlib import Path, PosixPath
from typing import Any
from unittest.mock import MagicMock

from pytest import MonkeyPatch
from toolforge_weld.kubernetes import K8sClient

from tests.helpers.fake_k8s import (
    K8S_CONTINUOUS_JOB_OBJ,
    K8S_CONTINUOUS_JOB_WITH_HEALTH_CHECK_OBJ,
    K8S_ONEOFF_JOB_OBJ,
    K8S_SCHEDULED_JOB_OBJ,
    get_continuous_job_fixture_as_job,
    get_continuous_job_with_health_check_fixture_as_job,
    get_fake_http_route,
    get_one_off_job_fixture_as_job,
)
from tests.helpers.fakes import get_dummy_webservice_job
from tests.utils import cases, patch_spec
from tjf.core.cron import CronExpression
from tjf.core.images import Image, ImageType
from tjf.core.models import (
    JOB_DEFAULT_MEMORY,
    WEBSERVICE_DEFAULT_MEMORY,
    EmailOption,
    HealthCheckType,
    HttpHealthCheck,
    JobType,
    MountOption,
    PortProtocol,
    ScheduledJob,
    ScriptHealthCheck,
)
from tjf.core.utils import format_quantity, parse_quantity
from tjf.runtimes.k8s import jobs
from tjf.runtimes.k8s.account import ToolAccount


class TestJobFromK8s:
    class TestScheduledJob:
        def test_preserves_special_schedules(self):
            expected_job = ScheduledJob(
                job_type=JobType.SCHEDULED,
                cmd="date",
                filelog=True,
                filelog_stderr=PosixPath("/data/project/tf-test/cronjobtest.err"),
                filelog_stdout=PosixPath("/data/project/tf-test/cronjobtest.out"),
                image=Image(
                    type=ImageType.STANDARD,
                    short_name="python3.11",
                    host="docker-registry.tools.wmflabs.org",
                    path="toolforge-python311-sssd-web",
                    tag="latest",
                    state="stable",
                    aliases=[
                        "toolforge-python311",
                        "toolforge-python311-sssd-base",
                        "toolforge-python311-sssd-web",
                    ],
                    webservice_defaults={
                        "command": [
                            "/usr/bin/webservice-runner",
                            "--type",
                            "uwsgi-python",
                            "--port",
                            "$PORT",
                        ],
                        "port": 8000,
                    },
                ),
                job_name="cronjobtest",
                tool_name="tf-test",
                schedule=CronExpression(
                    text="@daily",
                    minute="13",
                    hour="13",
                    day="*",
                    month="*",
                    day_of_week="*",
                ),
                k8s_object=K8S_SCHEDULED_JOB_OBJ,
                retry=0,
                memory=format_quantity(parse_quantity("0.5Gi")),
                cpu=format_quantity(parse_quantity("0.5")),
                emails=EmailOption.none,
                mount=MountOption.ALL,
                timeout=0,
                status_short="Unknown",
                status_long="Unknown",
            )

            gotten_job = jobs.get_scheduled_job_from_k8s_object(
                k8s_object=K8S_SCHEDULED_JOB_OBJ,
                default_cpu_limit="1000m",
                tool_name="some-tool",
            )

            assert gotten_job.model_dump() == expected_job.model_dump()

    class TestOneoffJob:
        def test_minimal_fields(self):
            expected_job = get_one_off_job_fixture_as_job(
                mount=MountOption.ALL, status_long="Unknown"
            )
            gotten_job = jobs.get_one_off_job_from_k8s_object(
                k8s_object=K8S_ONEOFF_JOB_OBJ,
                default_cpu_limit="1000m",
                tool_name="some-tool",
            )

            assert gotten_job.model_dump() == expected_job.model_dump()

        def test_all_fields(self):
            k8s_object = patch_spec(
                spec=K8S_ONEOFF_JOB_OBJ, patch={"spec": {"backoffLimit": 5}}
            )
            expected_job = get_one_off_job_fixture_as_job(
                retry=5,
                k8s_object=k8s_object,
                mount=MountOption.ALL,
                status_long="Unknown",
            )

            gotten_job = jobs.get_one_off_job_from_k8s_object(
                k8s_object=k8s_object,
                default_cpu_limit="1000m",
                tool_name="some-tool",
            )

            assert gotten_job.model_dump() == expected_job.model_dump()

    class TestContinuousJob:
        def test_minimal_fields(self, fake_tool_account: ToolAccount):
            fake_tool_account.k8s_cli.get_objects = MagicMock(
                spec=K8sClient.get_objects, return_value=[]
            )
            expected_job = get_continuous_job_fixture_as_job(
                add_status=False, filelog=False
            )

            gotten_job = jobs.get_continuous_job_from_k8s_object(
                k8s_object=K8S_CONTINUOUS_JOB_OBJ,
                default_cpu_limit="1000m",
                tool_account=fake_tool_account,
            )

            assert gotten_job.model_dump() == expected_job.model_dump()
            fake_tool_account.k8s_cli.get_objects.assert_called_once()

        def test_all_fields(self, fake_tool_account: ToolAccount):
            fake_tool_account.k8s_cli.get_objects = MagicMock(
                spec=K8sClient.get_objects, return_value=[]
            )
            expected_job = get_continuous_job_fixture_as_job(
                add_status=False, filelog=False
            )

            gotten_job = jobs.get_continuous_job_from_k8s_object(
                k8s_object=K8S_CONTINUOUS_JOB_OBJ,
                default_cpu_limit="1000m",
                tool_account=fake_tool_account,
            )

            assert gotten_job.model_dump() == expected_job.model_dump()
            fake_tool_account.k8s_cli.get_objects.assert_called_once()

        def test_sets_publish_when_httproute_exists(
            self, fake_tool_account: ToolAccount
        ):
            fake_tool_account.k8s_cli.get_objects = MagicMock(
                spec=K8sClient.get_objects, return_value=[get_fake_http_route()]
            )
            k8s_object = deepcopy(K8S_CONTINUOUS_JOB_OBJ)
            k8s_object["spec"]["template"]["spec"]["containers"][0]["ports"] = [
                {"containerPort": 8080, "protocol": "TCP"}
            ]
            expected_job = get_continuous_job_fixture_as_job(
                add_status=False,
                filelog=False,
                port=8080,
                publish="/",
                k8s_object=k8s_object,
            )

            gotten_job = jobs.get_continuous_job_from_k8s_object(
                k8s_object=k8s_object,
                default_cpu_limit="1000m",
                tool_account=fake_tool_account,
            )

            assert gotten_job.model_dump() == expected_job.model_dump()
            fake_tool_account.k8s_cli.get_objects.assert_called_once()

        def test_health_check_matches_for_buildservice_when_not_prefixed_with_launcher(
            self, fake_tool_account: ToolAccount
        ):
            """This test is for backwards compatibility, new healthchecks should have the prefix."""
            fake_tool_account.k8s_cli.get_objects = MagicMock(
                spec=K8sClient.get_objects, return_value=[]
            )
            expected_job = get_continuous_job_with_health_check_fixture_as_job(
                add_status=False, filelog=False
            )

            gotten_job = jobs.get_continuous_job_from_k8s_object(
                k8s_object=K8S_CONTINUOUS_JOB_WITH_HEALTH_CHECK_OBJ,
                default_cpu_limit="1000m",
                tool_account=fake_tool_account,
            )

            assert gotten_job.model_dump() == expected_job.model_dump()
            fake_tool_account.k8s_cli.get_objects.assert_called_once()

        def test_health_check_matches_for_buildservice_when_prefixed_with_launcher(
            self, fake_tool_account: ToolAccount
        ):
            fake_tool_account.k8s_cli.get_objects = MagicMock(
                spec=K8sClient.get_objects, return_value=[]
            )
            K8S_DEPLOYMENT_WITH_HEALTH_CHECK_WITH_LAUNCHER_OBJ = deepcopy(
                K8S_CONTINUOUS_JOB_WITH_HEALTH_CHECK_OBJ
            )
            K8S_DEPLOYMENT_WITH_HEALTH_CHECK_WITH_LAUNCHER_OBJ["spec"]["template"][
                "spec"
            ]["containers"][0]["startupProbe"]["exec"]["command"] = [
                "launcher",
                "procfile_entry",
            ]
            K8S_DEPLOYMENT_WITH_HEALTH_CHECK_WITH_LAUNCHER_OBJ["spec"]["template"][
                "spec"
            ]["containers"][0]["livenessProbe"]["exec"]["command"] = [
                "launcher",
                "procfile_entry",
            ]
            expected_job = get_continuous_job_with_health_check_fixture_as_job(
                add_status=False,
                filelog=False,
                health_check=ScriptHealthCheck(
                    script="procfile_entry", type=HealthCheckType.SCRIPT
                ),
                k8s_object=K8S_DEPLOYMENT_WITH_HEALTH_CHECK_WITH_LAUNCHER_OBJ,
            )

            gotten_job = jobs.get_continuous_job_from_k8s_object(
                k8s_object=K8S_DEPLOYMENT_WITH_HEALTH_CHECK_WITH_LAUNCHER_OBJ,
                default_cpu_limit="1000m",
                tool_account=fake_tool_account,
            )

            assert gotten_job.model_dump() == expected_job.model_dump()
            fake_tool_account.k8s_cli.get_objects.assert_called_once()

        def test_health_check_falls_back_to_join_when_no_wrapper_or_launcher(
            self, fake_tool_account: ToolAccount
        ):
            """
            This test is for backwards compatibility, all jobs should have either launcher or wrapper, but just in case.
            """
            fake_tool_account.k8s_cli.get_objects = MagicMock(
                spec=K8sClient.get_objects, return_value=[]
            )
            K8S_DEPLOYMENT_WITH_HEALTH_CHECK_WITH_LAUNCHER_OBJ = deepcopy(
                K8S_CONTINUOUS_JOB_WITH_HEALTH_CHECK_OBJ
            )
            K8S_DEPLOYMENT_WITH_HEALTH_CHECK_WITH_LAUNCHER_OBJ["spec"]["template"][
                "spec"
            ]["containers"][0]["startupProbe"]["exec"]["command"] = [
                "some",
                "command",
            ]
            K8S_DEPLOYMENT_WITH_HEALTH_CHECK_WITH_LAUNCHER_OBJ["spec"]["template"][
                "spec"
            ]["containers"][0]["livenessProbe"]["exec"]["command"] = [
                "some",
                "command",
            ]
            expected_job = get_continuous_job_with_health_check_fixture_as_job(
                add_status=False,
                filelog=False,
                health_check=ScriptHealthCheck(
                    script="some command", type=HealthCheckType.SCRIPT
                ),
                k8s_object=K8S_DEPLOYMENT_WITH_HEALTH_CHECK_WITH_LAUNCHER_OBJ,
            )

            gotten_job = jobs.get_continuous_job_from_k8s_object(
                k8s_object=K8S_DEPLOYMENT_WITH_HEALTH_CHECK_WITH_LAUNCHER_OBJ,
                default_cpu_limit="1000m",
                tool_account=fake_tool_account,
            )

            assert gotten_job.model_dump() == expected_job.model_dump()
            fake_tool_account.k8s_cli.get_objects.assert_called_once()


class TestGetJobForK8s:
    # most of this is tested already in test_runtime.TestGetJob
    class TestContinuousJob:
        @cases(
            "input_params,match",
            [
                "Test restartPolicy is set to Always",
                [
                    {},
                    lambda k8s_obj: (
                        k8s_obj["spec"]["template"]["spec"]["restartPolicy"] == "Always"
                    ),
                ],
            ],
            [
                "Test replicas default is 1",
                [{}, lambda k8s_obj: k8s_obj["spec"]["replicas"] == 1],
            ],
            [
                "Test replicas set to 2",
                [{"replicas": 2}, lambda k8s_obj: k8s_obj["spec"]["replicas"] == 2],
            ],
            [
                "Test mount none for buildservice image",
                [
                    {
                        "mount": MountOption.NONE,
                        "image": Image(
                            short_name="tool-some-tool/some-container:latest",
                            host="harbor.example.org",
                            path="tool-some-tool/some_container",
                            tag="latest",
                            type=ImageType.BUILDSERVICE,
                        ),
                    },
                    lambda k8s_obj: (
                        k8s_obj["metadata"]["labels"]["toolforge.org/mount-storage"]
                        == "none"
                    ),
                ],
            ],
            [
                "Test mount all for buildservice image",
                [
                    {
                        "mount": MountOption.ALL,
                        "image": Image(
                            short_name="tool-some-tool/some-container:latest",
                            host="harbor.example.org",
                            path="tool-some-tool/some-container",
                            tag="latest",
                            type=ImageType.BUILDSERVICE,
                        ),
                    },
                    lambda k8s_obj: (
                        k8s_obj["metadata"]["labels"]["toolforge.org/mount-storage"]
                        == "all"
                    ),
                ],
            ],
            [
                "Test mount all for non-buildservice image",
                [
                    {
                        "mount": MountOption.ALL,
                        "image": Image(
                            short_name="bullseye",
                            host="docker-registry.tools.wmflabs.org",
                            path="toolforge-bullseye-sssd",
                            tag="latest",
                            type=ImageType.STANDARD,
                            state="stable",
                        ),
                    },
                    lambda k8s_obj: (
                        k8s_obj["metadata"]["labels"]["toolforge.org/mount-storage"]
                        == "all"
                    ),
                ],
            ],
            [
                "Test memory request is the memory limit by default",
                [
                    {},
                    lambda k8s_obj: (
                        parse_quantity(
                            k8s_obj["spec"]["template"]["spec"]["containers"][0][
                                "resources"
                            ]["requests"]["memory"]
                        )
                        == parse_quantity(
                            k8s_obj["spec"]["template"]["spec"]["containers"][0][
                                "resources"
                            ]["limits"]["memory"]
                        )
                    ),
                ],
            ],
            [
                "Test filelog true",
                [
                    {
                        "mount": MountOption.ALL,
                        "filelog": True,
                        "filelog_stderr": Path("/data/project/some-tool/migrate.err"),
                        "filelog_stdout": Path("/data/project/some-tool/migrate.out"),
                    },
                    # TODO: maybe make this check less flaky
                    lambda k8s_obj: (
                        k8s_obj["metadata"]["labels"]["toolforge.org/mount-storage"]
                        == "all"
                        and "exec 1>>/data/project/some-tool/migrate.out;exec 2>>/data/project/some-tool/migrate.err;"
                        in k8s_obj["spec"]["template"]["spec"]["containers"][0][
                            "command"
                        ][3]
                    ),
                ],
            ],
            [
                "Test filelog true with custom stderr and stdout",
                [
                    {
                        "mount": MountOption.ALL,
                        "filelog": True,
                        "filelog_stderr": Path("/custom/stderr.err"),
                        "filelog_stdout": Path("/custom/stdout.out"),
                    },
                    # TODO: maybe make this check less flaky
                    lambda k8s_obj: (
                        k8s_obj["metadata"]["labels"]["toolforge.org/mount-storage"]
                        == "all"
                        and "exec 1>>/custom/stdout.out;exec 2>>/custom/stderr.err;"
                        in k8s_obj["spec"]["template"]["spec"]["containers"][0][
                            "command"
                        ][3]
                    ),
                ],
            ],
            [
                "Test no PORT env set if job has no port set",
                [
                    {},
                    lambda k8s_obj: all(
                        env["name"] != "PORT"
                        for env in k8s_obj["spec"]["template"]["spec"]["containers"][0][
                            "env"
                        ]
                    ),
                ],
            ],
            [
                "Test PORT env set if job has port set",
                [
                    {"port": 12345},
                    lambda k8s_obj: any(
                        env == {"name": "PORT", "value": "12345"}
                        for env in k8s_obj["spec"]["template"]["spec"]["containers"][0][
                            "env"
                        ]
                    ),
                ],
            ],
            [
                "Test port without health-check or protocol sets default health-check and port",
                [
                    {"port": 12345},
                    lambda k8s_obj: (
                        k8s_obj["spec"]["template"]["spec"]["containers"][0]["ports"][
                            0
                        ]["containerPort"]
                        == 12345
                        and k8s_obj["spec"]["template"]["spec"]["containers"][0][
                            "ports"
                        ][0]["protocol"]
                        == PortProtocol.TCP.value.upper()
                        and k8s_obj["spec"]["template"]["spec"]["containers"][0][
                            "startupProbe"
                        ]["tcpSocket"]["port"]
                        == 12345
                        and k8s_obj["spec"]["template"]["spec"]["containers"][0][
                            "livenessProbe"
                        ]["tcpSocket"]["port"]
                        == 12345
                    ),
                ],
            ],
            [
                "Test port with udp protocol, without health-check sets default probes and port",
                [
                    {"port": 12345, "port_protocol": PortProtocol.UDP},
                    lambda k8s_obj: (
                        k8s_obj["spec"]["template"]["spec"]["containers"][0]["ports"][
                            0
                        ]["containerPort"]
                        == 12345
                        and k8s_obj["spec"]["template"]["spec"]["containers"][0][
                            "ports"
                        ][0]["protocol"]
                        == PortProtocol.UDP.value.upper()
                        and "startupProbe"
                        not in k8s_obj["spec"]["template"]["spec"]["containers"][0]
                        and "livenessProbe"
                        not in k8s_obj["spec"]["template"]["spec"]["containers"][0]
                    ),
                ],
            ],
            [
                "Test port with http health-check sets http probes and port",
                [
                    {
                        "port": 12345,
                        "health_check": HttpHealthCheck(path="/healthz", type="http"),
                    },
                    lambda k8s_obj: (
                        k8s_obj["spec"]["template"]["spec"]["containers"][0]["ports"][
                            0
                        ]["containerPort"]
                        == 12345
                        and k8s_obj["spec"]["template"]["spec"]["containers"][0][
                            "startupProbe"
                        ]["httpGet"]["port"]
                        == 12345
                        and k8s_obj["spec"]["template"]["spec"]["containers"][0][
                            "livenessProbe"
                        ]["httpGet"]["port"]
                        == 12345
                        and k8s_obj["spec"]["template"]["spec"]["containers"][0][
                            "startupProbe"
                        ]["httpGet"]["path"]
                        == "/healthz"
                        and k8s_obj["spec"]["template"]["spec"]["containers"][0][
                            "livenessProbe"
                        ]["httpGet"]["path"]
                        == "/healthz"
                    ),
                ],
            ],
            [
                "Test script health-check sets exec probes",
                [
                    {
                        "port": 12345,
                        "health_check": ScriptHealthCheck(
                            script="dummy-command", type="script"
                        ),
                    },
                    lambda k8s_obj: (
                        k8s_obj["spec"]["template"]["spec"]["containers"][0]["ports"][
                            0
                        ]["containerPort"]
                        == 12345
                        and k8s_obj["spec"]["template"]["spec"]["containers"][0][
                            "startupProbe"
                        ]["exec"]["command"]
                        == ["/bin/sh", "-c", "dummy-command"]
                        and k8s_obj["spec"]["template"]["spec"]["containers"][0][
                            "livenessProbe"
                        ]["exec"]["command"]
                        == ["/bin/sh", "-c", "dummy-command"]
                    ),
                ],
            ],
            [
                "Test emails defaults to none",
                [
                    {},
                    lambda k8s_obj: (
                        k8s_obj["metadata"]["labels"]["jobs.toolforge.org/emails"]
                        == "none"
                    ),
                ],
            ],
            [
                "Test emails set to none",
                [
                    {"emails": EmailOption.none},
                    lambda k8s_obj: (
                        k8s_obj["metadata"]["labels"]["jobs.toolforge.org/emails"]
                        == "none"
                    ),
                ],
            ],
            [
                "Test emails set to onfailure",
                [
                    {"emails": EmailOption.onfailure},
                    lambda k8s_obj: (
                        k8s_obj["metadata"]["labels"]["jobs.toolforge.org/emails"]
                        == "onfailure"
                    ),
                ],
            ],
            [
                "Test emails set to all",
                [
                    {"emails": EmailOption.all},
                    lambda k8s_obj: (
                        k8s_obj["metadata"]["labels"]["jobs.toolforge.org/emails"]
                        == "all"
                    ),
                ],
            ],
            [
                "Test emails set to onfinish",
                [
                    {"emails": EmailOption.onfinish},
                    lambda k8s_obj: (
                        k8s_obj["metadata"]["labels"]["jobs.toolforge.org/emails"]
                        == "onfinish"
                    ),
                ],
            ],
            [
                "Test jobname",
                [
                    {"job_name": "my-dummy-job"},
                    lambda k8s_obj: (
                        k8s_obj["metadata"]["labels"]["app.kubernetes.io/name"]
                        == "my-dummy-job"
                        and k8s_obj["metadata"]["name"] == "my-dummy-job"
                        and k8s_obj["spec"]["template"]["metadata"]["labels"][
                            "app.kubernetes.io/name"
                        ]
                        == "my-dummy-job"
                        and k8s_obj["spec"]["selector"]["matchLabels"][
                            "app.kubernetes.io/name"
                        ]
                        == "my-dummy-job"
                    ),
                ],
            ],
            [
                "Test topologySpreadConstraints is set",
                [
                    {"job_name": "my-dummy-job"},
                    lambda k8s_obj: (
                        k8s_obj["spec"]["template"]["spec"]["topologySpreadConstraints"]
                        == [
                            {
                                "maxSkew": 1,
                                "topologyKey": "kubernetes.io/hostname",
                                "whenUnsatisfiable": "ScheduleAnyway",
                                "labelSelector": {
                                    "matchLabels": {
                                        "toolforge": "tool",
                                        "app.kubernetes.io/managed-by": "toolforge-jobs-framework",
                                        "app.kubernetes.io/created-by": "some-tool",
                                        "app.kubernetes.io/name": "my-dummy-job",
                                    }
                                },
                            }
                        ]
                    ),
                ],
            ],
            [
                "Test selector labels are set",
                [
                    {"job_name": "my-dummy-job"},
                    lambda k8s_obj: (
                        k8s_obj["spec"]["selector"]
                        == {
                            "matchLabels": {
                                "toolforge": "tool",
                                "app.kubernetes.io/managed-by": "toolforge-jobs-framework",
                                "app.kubernetes.io/created-by": "some-tool",
                                "app.kubernetes.io/name": "my-dummy-job",
                            }
                        }
                    ),
                ],
            ],
        )
        def test_generates_expected_k8s_object(
            self,
            monkeypatch: MonkeyPatch,
            input_params: dict[str, Any],
            match: Callable[[dict[str, Any]], bool],
        ):
            my_job = get_continuous_job_fixture_as_job(add_status=False, **input_params)
            monkeypatch.setattr(
                jobs, "_get_tool_account_uid", lambda *args, **kwargs: "12345"
            )

            gotten_k8s_obj = jobs.get_job_for_k8s(job=my_job, default_cpu_limit="1000m")

            assert match(gotten_k8s_obj)

        def test_continuous_job_uses_default_memory_request_and_limit(
            self, monkeypatch: MonkeyPatch
        ):
            my_job = get_continuous_job_fixture_as_job(add_status=False)
            monkeypatch.setattr(
                jobs, "_get_tool_account_uid", lambda *args, **kwargs: "12345"
            )

            gotten_k8s_obj = jobs.get_job_for_k8s(job=my_job, default_cpu_limit="1000m")

            resources = gotten_k8s_obj["spec"]["template"]["spec"]["containers"][0][
                "resources"
            ]
            assert parse_quantity(resources["requests"]["memory"]) == parse_quantity(
                JOB_DEFAULT_MEMORY
            )
            assert parse_quantity(resources["limits"]["memory"]) == parse_quantity(
                JOB_DEFAULT_MEMORY
            )

        def test_webservice_job_uses_webservice_memory_request_and_default_limit(
            self, monkeypatch: MonkeyPatch
        ):
            # Core resolves the job before it sends it to the runtime.
            my_job = get_dummy_webservice_job().to_continuous_job().get_resolved_job()
            monkeypatch.setattr(
                jobs, "_get_tool_account_uid", lambda *args, **kwargs: "12345"
            )

            gotten_k8s_obj = jobs.get_job_for_k8s(job=my_job, default_cpu_limit="1000m")

            resources = gotten_k8s_obj["spec"]["template"]["spec"]["containers"][0][
                "resources"
            ]
            assert parse_quantity(resources["requests"]["memory"]) == parse_quantity(
                WEBSERVICE_DEFAULT_MEMORY
            )
            assert parse_quantity(resources["limits"]["memory"]) == parse_quantity(
                JOB_DEFAULT_MEMORY
            )

        def test_ignores_default_memory_when_memory_is_set(
            self, monkeypatch: MonkeyPatch
        ):
            my_job = get_continuous_job_fixture_as_job(add_status=False, memory="1Gi")
            my_job._default_memory = "64Mi"
            monkeypatch.setattr(
                jobs, "_get_tool_account_uid", lambda *args, **kwargs: "12345"
            )

            gotten_k8s_obj = jobs.get_job_for_k8s(job=my_job, default_cpu_limit="1000m")

            resources = gotten_k8s_obj["spec"]["template"]["spec"]["containers"][0][
                "resources"
            ]
            assert parse_quantity(resources["requests"]["memory"]) == parse_quantity(
                "512Mi"
            )
