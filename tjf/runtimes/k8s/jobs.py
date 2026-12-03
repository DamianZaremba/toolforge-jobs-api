import json
import pwd
import shlex
import time
from copy import deepcopy
from enum import StrEnum
from functools import cache
from logging import getLogger
from typing import Any, cast

import requests
from toolforge_weld.kubernetes import K8sClient, MountOption, parse_quantity
from toolforge_weld.logs import LogEntry

from tjf.core.images import Image
from tjf.runtimes.exceptions import AlreadyExistsInRuntime
from tjf.runtimes.k8s.account import ToolAccount
from tjf.runtimes.k8s.k8s_errors import K8sAlreadyExists, get_error_from_k8s_response

from ...core.cron import CronExpression
from ...core.error import TjfError, TjfValidationError
from ...core.images import ImageType
from ...core.models import (
    JOB_DEFAULT_CPU,
    JOB_DEFAULT_MEMORY,
    AnyFileLogJob,
    AnyJob,
    Command,
    CommonOptions,
    ContinuousJob,
    EmailOption,
    HealthCheckType,
    HttpHealthCheck,
    JobType,
    OneOffJob,
    ScheduledJob,
    ScriptHealthCheck,
)
from ...core.utils import format_quantity, parse_and_format_mem
from .command import get_command_for_k8s, get_command_from_k8s
from .healthchecks import get_healthcheck_for_k8s
from .labels import generate_labels, labels_selector
from .utils import dict_get_object

K8S_OBJECT_TYPE = dict[str, Any]
# tell kubernetes to delete jobs this many seconds after they finish
JOB_TTLAFTERFINISHED = 30
# k8s default is 30s, but our HTTP request timeout is also 30s and
# on the restart command we need to delete things, wait for them to be
# gone, and then start a new thing. a lower timeout will ensure that
# the entire restart cycle can happen within a single request while
# still giving some grace for jobs to quit after the initial SIGTERM.
JOB_TERMINATION_GRACE_PERIOD = 15
JOB_CONTAINER_NAME = "job"
JOB_PROGRESS_DEADLINE_SECONDS = 600


LOGGER = getLogger(__name__)


class K8sKind(StrEnum):
    JOBS = "jobs"
    DEPLOYMENTS = "deployments"
    CRONJOBS = "cronjobs"
    PODS = "pods"
    SERVICES = "services"
    EVENTS = "events"
    LIMIT_RANGES = "limitranges"
    RESOURCE_QUOTAS = "resourcequotas"
    HTTP_ROUTES = "httproutes"


def get_job_for_k8s(job: AnyJob, default_cpu_limit: str) -> K8S_OBJECT_TYPE:
    if isinstance(job, ScheduledJob):
        return get_k8s_cronjob_object(job=job, default_cpu_limit=default_cpu_limit)
    elif isinstance(job, ContinuousJob):
        return get_k8s_deployment_object(job=job, default_cpu_limit=default_cpu_limit)
    elif isinstance(job, OneOffJob):
        return get_k8s_job_object(job=job, default_cpu_limit=default_cpu_limit)
    else:
        raise TjfError(f"Invalid job type {job.job_type}")


def _get_namespace(tool_name: str) -> str:
    return f"tool-{tool_name}"


def get_k8s_cronjob_object(
    job: ScheduledJob, default_cpu_limit: str
) -> K8S_OBJECT_TYPE:
    labels = generate_labels(
        jobname=job.job_name,
        tool_name=job.tool_name,
        job_type=job.job_type,
        filelog=job.filelog,
        emails=job.emails.value,
        mount=job.mount,
    )
    obj: dict[str, Any] = {
        "apiVersion": K8sClient.VERSIONS[K8sKind.CRONJOBS],
        "metadata": {
            "name": job.job_name,
            "namespace": _get_namespace(tool_name=job.tool_name),
            "labels": labels,
            "annotations": {
                "jobs.toolforge.org/cron-expression": job.schedule.text,
            },
        },
        "spec": {
            "schedule": str(job.schedule),
            # the history limit is needed so we have time to collect the logs
            "successfulJobsHistoryLimit": 1,
            "failedJobsHistoryLimit": 1,
            "concurrencyPolicy": "Forbid",
            "startingDeadlineSeconds": 30,
            "jobTemplate": {
                "spec": {
                    "template": _get_common_k8s_podtemplate(
                        job=job, default_cpu_limit=default_cpu_limit
                    ),
                    "ttlSecondsAfterFinished": JOB_TTLAFTERFINISHED,
                    "backoffLimit": job.retry,
                }
            },
        },
    }
    if job.timeout:
        obj["spec"]["jobTemplate"]["spec"]["activeDeadlineSeconds"] = job.timeout

    return obj


def _get_common_k8s_podtemplate(
    *, job: AnyFileLogJob, default_cpu_limit: str
) -> dict[str, Any]:
    labels = generate_labels(
        jobname=job.job_name,
        tool_name=job.tool_name,
        job_type=job.job_type,
        filelog=job.filelog,
        emails=job.emails.value,
        mount=job.mount,
    )

    command = Command(
        user_command=job.cmd,
        filelog=job.filelog,
        filelog_stdout=job.filelog_stdout,
        filelog_stderr=job.filelog_stderr,
    )

    if job.image.type is None:
        raise TjfValidationError(f"Unexpected job without image type: {job}")

    if job.image.type == ImageType.BUILDSERVICE and not job.cmd.startswith("launcher "):
        LOGGER.debug(
            f"Found a buildservice image without launcher, prefixing the command: {job}"
        )
        # this allows using either a procfile entry point or any command as command
        # for a buildservice-based job
        command = Command(
            user_command=f"launcher {job.cmd}",
            filelog=job.filelog,
            filelog_stdout=job.filelog_stdout,
            filelog_stderr=job.filelog_stderr,
        )
    else:
        LOGGER.debug(
            f"Found a non-buildservice image, or command already starting with launcher, skipping prefix: {job}"
        )

    generated_command = get_command_for_k8s(
        command=command, is_buildservice=job.image.type == ImageType.BUILDSERVICE
    )

    if job.image.type and job.image.type.use_standard_nfs():
        working_dir = f"/data/project/{job.tool_name}"
        env = []
    else:
        working_dir = None
        env = [
            {
                "name": "NO_HOME",
                "value": "a buildservice pod does not need a home env",
            }
        ]

    if (
        job.image.type != ImageType.BUILDSERVICE
        and not job.mount.supports_non_buildservice
    ):
        raise TjfValidationError(
            f"Mount type {job.mount.value} is only supported for build service images"
        )

    return {
        "metadata": {"labels": labels},
        "spec": {
            "restartPolicy": "Never",
            "terminationGracePeriodSeconds": JOB_TERMINATION_GRACE_PERIOD,
            "securityContext": _generate_pod_security_context(tool_name=job.tool_name),
            "containers": [
                {
                    "name": JOB_CONTAINER_NAME,
                    "image": job.image.to_full_url(),
                    "workingDir": working_dir,
                    "env": env,
                    "command": generated_command.command,
                    "args": generated_command.args,
                    "resources": _generate_container_resources(
                        job=job, default_cpu_limit=default_cpu_limit
                    ),
                    "securityContext": _generate_container_security_context(
                        tool_name=job.tool_name
                    ),
                }
            ],
            "topologySpreadConstraints": [
                {
                    "maxSkew": 1,
                    "topologyKey": "kubernetes.io/hostname",
                    "whenUnsatisfiable": "ScheduleAnyway",
                    "labelSelector": {
                        "matchLabels": generate_labels(
                            jobname=job.job_name,
                            tool_name=job.tool_name,
                            version=False,
                            job_type=None,
                        ),
                    },
                }
            ],
        },
    }


def _get_deployment_k8s_podtemplate(
    *, job: ContinuousJob, default_cpu_limit: str
) -> dict[str, Any]:
    probes = get_healthcheck_for_k8s(
        health_check=job.health_check,
        port=job.port,
        port_protocol=job.port_protocol,
        is_buildservice=job.image.type == ImageType.BUILDSERVICE,
    )

    podtemplate = _get_common_k8s_podtemplate(
        job=job, default_cpu_limit=default_cpu_limit
    )
    ports = {}
    env = podtemplate["spec"]["containers"][0]["env"]
    if job.port:
        ports = {
            "ports": [
                {"containerPort": job.port, "protocol": job.port_protocol.upper()}
            ]
        }
        env = [*env, {"name": "PORT", "value": str(job.port)}]

    podtemplate["spec"]["restartPolicy"] = "Always"
    podtemplate["spec"]["containers"][0].update(probes)
    podtemplate["spec"]["containers"][0].update(ports)
    podtemplate["spec"]["containers"][0]["env"] = env
    return podtemplate


@cache
def _get_project() -> str:
    with open("/etc/wmcs-project", "r") as f:
        return f.read().rstrip("\n")


@cache
def _get_tool_account_uid(tool_account_name: str) -> int:
    project = _get_project()
    unix_user = f"{project}.{tool_account_name}"
    tool_account_uid = pwd.getpwnam(unix_user).pw_uid

    return tool_account_uid


# see https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#podsecuritycontext-v1-core
def _generate_pod_security_context(tool_name: str) -> dict[str, Any]:
    tool_uid = _get_tool_account_uid(tool_name)

    return {
        "fsGroup": tool_uid,
        "runAsGroup": tool_uid,
        "runAsNonRoot": True,
        "runAsUser": tool_uid,
        "seccompProfile": {"type": "RuntimeDefault"},
    }


# see https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#securitycontext-v1-core
def _generate_container_security_context(tool_name: str) -> dict[str, Any]:
    tool_uid = _get_tool_account_uid(tool_name)

    return {
        "allowPrivilegeEscalation": False,
        "capabilities": {
            "drop": ["ALL"],
        },
        "privileged": False,
        # RW container root fs so tmp files can be created without additional volume mounts
        "readOnlyRootFilesystem": False,
        "runAsGroup": tool_uid,
        "runAsNonRoot": True,
        "runAsUser": tool_uid,
    }


def _generate_container_resources(
    job: AnyJob, default_cpu_limit: str
) -> dict[str, Any]:
    container_resources: dict[str, Any] = {"requests": {}, "limits": {}}

    decimal_memory = parse_quantity(job.memory)
    # Only continuous jobs have a default memory, and webservices change it.
    default_memory = getattr(job, "_default_memory", None)
    if default_memory and "memory" not in job.model_fields_set:
        container_resources["requests"]["memory"] = default_memory
    elif decimal_memory <= parse_quantity(JOB_DEFAULT_MEMORY):
        container_resources["requests"]["memory"] = job.memory
    else:
        container_resources["requests"]["memory"] = str(decimal_memory / 2)
    container_resources["limits"]["memory"] = job.memory

    dec_cpu = parse_quantity(job.cpu)
    if dec_cpu == parse_quantity(JOB_DEFAULT_CPU):
        # if using the default, make the limit a bit higher to give the user some leeway
        # half of the current worker size
        container_resources["limits"]["cpu"] = default_cpu_limit
    else:
        # if it was manually specified, then trust the user
        container_resources["limits"]["cpu"] = str(dec_cpu)
    container_resources["requests"]["cpu"] = str(dec_cpu)

    return container_resources


def get_k8s_deployment_object(
    job: ContinuousJob, default_cpu_limit: str
) -> K8S_OBJECT_TYPE:
    labels = generate_labels(
        jobname=job.job_name,
        tool_name=job.tool_name,
        job_type=job.job_type,
        filelog=job.filelog,
        emails=job.emails.value,
        mount=job.mount,
    )

    replicas = job.replicas

    # see https://kubernetes.io/docs/concepts/workloads/controllers/deployment/#recreate-deployment
    # see T375366
    strategy = "Recreate" if replicas == 1 else "RollingUpdate"

    obj = {
        "apiVersion": K8sClient.VERSIONS[K8sKind.DEPLOYMENTS],
        "metadata": {
            "name": job.job_name,
            "namespace": _get_namespace(tool_name=job.tool_name),
            "labels": labels,
        },
        "spec": {
            "replicas": replicas,
            "progressDeadlineSeconds": JOB_PROGRESS_DEADLINE_SECONDS,
            "strategy": {
                "type": strategy,
            },
            "template": _get_deployment_k8s_podtemplate(
                job=job, default_cpu_limit=default_cpu_limit
            ),
            "selector": {
                "matchLabels": generate_labels(
                    jobname=job.job_name,
                    tool_name=job.tool_name,
                    version=False,
                    job_type=None,
                ),
            },
        },
    }

    return obj


def get_k8s_job_object(job: OneOffJob, default_cpu_limit: str) -> K8S_OBJECT_TYPE:
    labels = generate_labels(
        jobname=job.job_name,
        tool_name=job.tool_name,
        job_type=job.job_type,
        filelog=job.filelog,
        emails=job.emails.value,
        mount=job.mount,
    )
    obj: dict[str, Any] = {
        "apiVersion": K8sClient.VERSIONS[K8sKind.CRONJOBS],
        "metadata": {
            "name": job.job_name,
            "namespace": _get_namespace(tool_name=job.tool_name),
            "labels": labels,
        },
        "spec": {
            "template": _get_common_k8s_podtemplate(
                job=job, default_cpu_limit=default_cpu_limit
            ),
            "ttlSecondsAfterFinished": JOB_TTLAFTERFINISHED,
            "backoffLimit": job.retry,
        },
    }

    return obj


def get_k8s_job_from_cronjob(k8s_cronjob: K8S_OBJECT_TYPE) -> K8S_OBJECT_TYPE:
    """Returns a Kubernetes manifest to run this CronJob once."""
    # This is largely based on kubectl code
    # https://github.com/kubernetes/kubernetes/blob/985c9202ccd250a5fe22c01faf0d8f83d804b9f3/staging/src/k8s.io/kubectl/pkg/cmd/create/create_job.go#L261

    k8s_job: dict[str, Any] = {"metadata": {}}

    # Set an unique name
    k8s_job["metadata"]["name"] = (
        f"{k8s_cronjob['metadata']['name']}-{int(time.time())}"
    )
    k8s_job["metadata"]["namespace"] = k8s_cronjob["metadata"]["namespace"]
    k8s_job["metadata"]["annotations"] = deepcopy(
        k8s_cronjob["spec"]["jobTemplate"].get("annotations", {})
    )
    k8s_job["metadata"]["labels"] = deepcopy(
        k8s_cronjob["spec"]["jobTemplate"].get("labels", {})
    )
    k8s_job["metadata"]["annotations"] = {"cronjob.kubernetes.io/instantiate": "manual"}
    k8s_job["metadata"]["ownerReferences"] = [
        {
            "apiVersion": K8sClient.VERSIONS[K8sKind.CRONJOBS],
            # this one can't be avoided
            "kind": "CronJob",
            "name": k8s_cronjob["metadata"]["name"],
            "uid": k8s_cronjob["metadata"]["uid"],
        }
    ]
    k8s_job["spec"] = deepcopy(k8s_cronjob["spec"]["jobTemplate"]["spec"])

    return k8s_job


def format_logs(entry: LogEntry) -> str:
    dumped = json.dumps(
        {
            "pod": entry.pod,
            "container": entry.container,
            "datetime": entry.datetime.replace(microsecond=0).isoformat("T"),
            "message": entry.message,
        }
    )

    return f"{dumped}\n"


def _get_command_from_k8s_object(
    k8s_object: dict[str, Any], job_type: JobType
) -> Command:
    spec = k8s_object["spec"]
    metadata = k8s_object["metadata"]

    podspec = spec
    if job_type == JobType.SCHEDULED:
        podspec = spec["jobTemplate"]["spec"]

    k8s_command = podspec["template"]["spec"]["containers"][0]["command"]
    k8s_arguments = podspec["template"]["spec"]["containers"][0].get("args", [])
    try:
        command = get_command_from_k8s(
            k8s_metadata=metadata, k8s_command=k8s_command, k8s_arguments=k8s_arguments
        )
    except Exception:
        LOGGER.exception(
            f"Unable to get command from k8s, \nk8s_metadata={metadata}\nk8s_command={k8s_command}\nk8s_arguments={k8s_arguments}"
        )
        raise

    return command


def _strip_launcher(command: Command, image: Image) -> str:
    # TODO: remove once we store the user command in storage, as we will not need to generate from k8s
    if image.type == ImageType.BUILDSERVICE and command.user_command.startswith(
        "launcher "
    ):
        return command.user_command.split(" ", 1)[-1]

    return command.user_command


def get_common_options_from_k8s(
    k8s_object: dict[str, Any],
    job_type: JobType,
    default_cpu_limit: str,
    tool_name: str,
) -> CommonOptions:
    # TODO: why not just index the dict directly instead of dict_get_object?
    spec = dict_get_object(k8s_object, "spec")
    if not spec:
        raise TjfError(
            "Invalid k8s object, did not contain a spec",
            data={"k8s_object": k8s_object},
        )

    metadata = dict_get_object(k8s_object, "metadata")
    if not metadata:
        raise TjfError(
            "Invalid k8s object, did not contain metadata",
            data={"k8s_object": k8s_object},
        )

    podspec = spec
    if job_type == JobType.SCHEDULED:
        podspec = spec["jobTemplate"]["spec"]

    job_name = metadata["name"]
    mount = MountOption(
        metadata["labels"].get("toolforge.org/mount-storage", MountOption.NONE)
    )
    emails = EmailOption(
        metadata["labels"].get("jobs.toolforge.org/emails", EmailOption.none.value)
    )
    imageurl = podspec["template"]["spec"]["containers"][0]["image"]
    image = Image.from_short_name_or_url(
        url_or_name=imageurl,
        tool_name=tool_name,
    )
    resources = podspec["template"]["spec"]["containers"][0].get("resources", {})
    resources_limits = resources.get("limits", {})
    memory = resources_limits.get(
        "memory", CommonOptions.model_fields["memory"].default
    )
    resources_requests = resources.get("requests", {})
    cpu_limit = resources_limits.get("cpu", default_cpu_limit)
    cpu_request = resources_requests.get(
        "cpu", CommonOptions.model_fields["cpu"].default
    )
    if parse_quantity(cpu_limit) == parse_quantity(default_cpu_limit) and (
        parse_quantity(cpu_request)
        == parse_quantity(CommonOptions.model_fields["cpu"].default)
    ):
        cpu = CommonOptions.model_fields["cpu"].default
    else:
        cpu = cpu_limit

    namespace = metadata["namespace"]
    tool_name = "".join(namespace.split("-", 1)[1:])
    params = {
        "job_name": job_name,
        "k8s_object": k8s_object,
        "tool_name": tool_name,
        "image": image,
        "mount": mount,
        "emails": emails,
        "memory": parse_and_format_mem(memory),
        "cpu": format_quantity(parse_quantity(cpu)),
    }

    return CommonOptions.model_validate(params)


def get_file_logging_params_from_k8s(
    k8s_object: dict[str, Any], job_type: JobType
) -> dict[str, Any]:
    metadata = dict_get_object(k8s_object, "metadata")
    if not metadata:
        raise TjfError(
            "Invalid k8s object, did not contain metadata",
            data={"k8s_object": k8s_object},
        )

    command = _get_command_from_k8s_object(k8s_object=k8s_object, job_type=job_type)

    return {
        "filelog": command.filelog,
        "filelog_stderr": command.filelog_stderr,
        "filelog_stdout": command.filelog_stdout,
    }


def get_one_off_job_from_k8s_object(
    k8s_object: dict[str, Any], default_cpu_limit: str, tool_name: str
) -> OneOffJob:
    common_options = get_common_options_from_k8s(
        k8s_object=k8s_object,
        job_type=JobType.ONE_OFF,
        default_cpu_limit=default_cpu_limit,
        tool_name=tool_name,
    )
    file_logging_params = get_file_logging_params_from_k8s(
        k8s_object=k8s_object, job_type=JobType.ONE_OFF
    )
    command = _get_command_from_k8s_object(
        k8s_object=k8s_object, job_type=JobType.ONE_OFF
    )
    user_command = _strip_launcher(command=command, image=common_options.image)

    podspec = dict_get_object(k8s_object, "spec")
    if not podspec:
        raise TjfError(
            "Invalid k8s object, did not contain a spec",
            data={"k8s_object": k8s_object},
        )
    retry = podspec.get("backoffLimit", 0)
    params = {
        "job_type": JobType.ONE_OFF,
        "retry": retry,
        "cmd": user_command,
        **common_options.model_dump(exclude_unset=True),
        **file_logging_params,
    }
    my_job = OneOffJob.model_validate(params)

    return my_job


def get_scheduled_job_from_k8s_object(
    k8s_object: dict[str, Any], default_cpu_limit: str, tool_name: str
) -> ScheduledJob:
    spec = dict_get_object(k8s_object, "spec")
    if not spec:
        raise TjfError(
            "Invalid k8s object, did not contain a spec", data={"k8s_object": object}
        )

    metadata = dict_get_object(k8s_object, "metadata")
    if not metadata:
        raise TjfError(
            "Invalid k8s object, did not contain metadata", data={"k8s_object": object}
        )

    common_options = get_common_options_from_k8s(
        k8s_object=k8s_object,
        job_type=JobType.SCHEDULED,
        default_cpu_limit=default_cpu_limit,
        tool_name=tool_name,
    )
    file_logging_params = get_file_logging_params_from_k8s(
        k8s_object=k8s_object, job_type=JobType.SCHEDULED
    )
    command = _get_command_from_k8s_object(
        k8s_object=k8s_object, job_type=JobType.SCHEDULED
    )
    user_command = _strip_launcher(command=command, image=common_options.image)

    if "annotations" in metadata:
        configured_schedule_str = metadata["annotations"].get(
            "jobs.toolforge.org/cron-expression", spec["schedule"]
        )
        LOGGER.debug(f"Got to schedule from annotation: {configured_schedule_str}")
    else:
        LOGGER.warning(f"Unable to read schedule from annotation: {metadata}")
        configured_schedule_str = spec["schedule"]

    # pass spec["schedule"] through CronExpression.parse because
    # the schedule of certain old tools can't be directly handled by CronExpression.from_job.
    # see T391786 for more details.
    # TODO: cleanup when T359649 is resolved.
    actual_schedule = str(
        CronExpression.parse(
            value=spec["schedule"],
            job_name=common_options.job_name,
            tool_name=common_options.tool_name,
        )
    )
    configured_schedule = CronExpression.parse(
        value=configured_schedule_str,
        job_name=common_options.job_name,
        tool_name=common_options.tool_name,
    ).text

    schedule = CronExpression.from_runtime(
        actual=actual_schedule,
        configured=configured_schedule,
    )

    timeout = (
        spec.get("jobTemplate", {}).get("spec", {}).get("activeDeadlineSeconds", 0)
    )
    retry = spec.get("jobTemplate", {}).get("spec", {}).get("backoffLimit", 0)
    params = {
        "job_type": JobType.SCHEDULED,
        "schedule": schedule,
        "timeout": timeout,
        "retry": retry,
        "cmd": user_command,
        **common_options.model_dump(exclude_unset=True),
        **file_logging_params,
    }

    my_job = ScheduledJob.model_validate(params)
    return my_job


def get_continuous_job_from_k8s_object(
    k8s_object: dict[str, Any], default_cpu_limit: str, tool_account: ToolAccount
) -> ContinuousJob:

    podspec = dict_get_object(k8s_object, "spec")
    if not podspec:
        raise TjfError(
            "Invalid k8s object, did not contain spec", data={"k8s_object": object}
        )

    container_port = podspec["template"]["spec"]["containers"][0].get("ports", [{}])[0]
    port = container_port.get(
        "containerPort", ContinuousJob.model_fields["port"].default
    )

    port_protocol = container_port.get(
        "protocol", ContinuousJob.model_fields["port_protocol"].default.value
    )
    if port_protocol:
        port_protocol = port_protocol.lower()

    replicas = podspec.get("replicas", ContinuousJob.model_fields["replicas"].default)

    health_check: ScriptHealthCheck | HttpHealthCheck | None = (
        ContinuousJob.model_fields["health_check"].default
    )
    container_spec = podspec["template"]["spec"]["containers"][0]
    if probe_exec := container_spec.get("startupProbe", {}).get("exec"):
        if probe_exec["command"][0] == "launcher":
            script = shlex.join(probe_exec["command"][1:])
        elif probe_exec["command"][0:2] == ["/bin/sh", "-c"]:
            script = probe_exec["command"][2]
        else:
            # Fallback, next time the job is recreated it should add the shell wrapper or launcher
            script = shlex.join(probe_exec["command"])
        health_check = ScriptHealthCheck(type=HealthCheckType.SCRIPT, script=script)
    elif container_spec.get("startupProbe", {}).get("httpGet", None):
        path = container_spec["startupProbe"]["httpGet"]["path"]
        health_check = HttpHealthCheck(type=HealthCheckType.HTTP, path=path)

    common_options = get_common_options_from_k8s(
        k8s_object=k8s_object,
        job_type=JobType.CONTINUOUS,
        default_cpu_limit=default_cpu_limit,
        tool_name=tool_account.name,
    )
    file_logging_params = get_file_logging_params_from_k8s(
        k8s_object=k8s_object, job_type=JobType.CONTINUOUS
    )
    command = _get_command_from_k8s_object(
        k8s_object=k8s_object, job_type=JobType.CONTINUOUS
    )
    user_command = _strip_launcher(command=command, image=common_options.image)

    httproute_selector = labels_selector(
        job_name=common_options.job_name,
        tool_name=tool_account.name,
        job_type=JobType.CONTINUOUS,
    )
    publish = ""
    if tool_account.k8s_cli.get_objects(
        kind=K8sKind.HTTP_ROUTES, label_selector=httproute_selector
    ):
        publish = "/"

    params = {
        "job_type": JobType.CONTINUOUS,
        "health_check": health_check,
        "replicas": replicas,
        "cmd": user_command,
        **common_options.model_dump(exclude_unset=True),
        **file_logging_params,
    }

    if port:
        params["port"] = port
        params["port_protocol"] = port_protocol

    if publish:
        params["publish"] = publish

    my_job = ContinuousJob.model_validate(params)
    return my_job


def get_k8s_objects_by_job_name(
    job_name: str,
    tool_account: ToolAccount,
    k8s_kind: str,
    job_type: JobType,
) -> list[dict[str, Any]]:
    label_selector = labels_selector(
        job_name=job_name, tool_name=tool_account.name, job_type=job_type
    )
    # this returns an empty list when there's no match
    return tool_account.k8s_cli.get_objects(
        kind=k8s_kind, label_selector=label_selector
    )


def job_exists_in_runtime(job: AnyJob, tool_account: ToolAccount) -> bool:
    match job.job_type:
        case JobType.CONTINUOUS:
            k8s_kind = K8sKind.DEPLOYMENTS
        case JobType.SCHEDULED:
            k8s_kind = K8sKind.CRONJOBS
        case JobType.ONE_OFF:
            k8s_kind = K8sKind.JOBS
        case _:
            raise TjfValidationError(f"Unknown job type {job.job_type}")

    return bool(
        get_k8s_objects_by_job_name(
            job_name=job.job_name,
            tool_account=tool_account,
            k8s_kind=k8s_kind,
            job_type=job.job_type,
        )
    )


def create_k8s_object_for_job(
    tool_account: ToolAccount, kind: K8sKind, spec: dict[str, Any], job: AnyJob
) -> dict[str, Any]:
    """Makes sure the created k8s object is labeled correctly to match the jobs-api job."""
    try:
        k8s_object = tool_account.k8s_cli.create_object(kind=kind, spec=spec)
    except K8sAlreadyExists as error:
        raise AlreadyExistsInRuntime(
            f"Object kind:{kind}, name:{spec.get('metadata', {}).get('name', 'noname')} already exists in runtime"
        ) from error
    except requests.exceptions.HTTPError as error:
        raise get_error_from_k8s_response(error=error, job=job, spec=spec)

    # Due to toolforge_weld not having typing hints
    return cast(dict[str, Any], k8s_object)


def delete_k8s_objects_for_job(
    job: AnyJob, kinds: list[str], tool_account: ToolAccount
) -> None:
    """
    It does not raise when the job does not exist, just silently continues (as opposed to k8s_cli.delete_object).
    """
    for object_type in kinds:
        tool_account.k8s_cli.delete_objects(
            kind=object_type,
            label_selector=labels_selector(
                job_name=job.job_name,
                tool_name=tool_account.name,
                job_type=job.job_type,
            ),
        )
