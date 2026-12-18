import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from eeclient.client import EESession
from pydantic import BaseModel, Field, computed_field
from typing import List, Optional, Any
from datetime import datetime

from eeclient.exceptions import EERestException

logger = logging.getLogger("eeclient")


class CamelCaseModel(BaseModel):
    model_config = {
        "populate_by_name": True,
        "alias_generator": lambda field_name: "".join(
            word.capitalize() if i > 0 else word
            for i, word in enumerate(field_name.split("_"))
        ),
    }


class Stage(CamelCaseModel):
    display_name: str
    # The Cloud API omits these fields on a stage until that stage has
    # reported progress, so they must be optional to avoid breaking polling
    # of a freshly-RUNNING task.
    complete_work_units: Optional[float] = None
    total_work_units: Optional[str] = None
    description: Optional[str] = None


class TaskMetadata(CamelCaseModel):
    type_info: str = Field(alias="@type")
    state: Optional[str] = None
    description: str
    priority: int
    create_time: datetime
    update_time: Optional[datetime] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    type: str
    destination_uris: Optional[List[str]] = None
    attempt: Optional[int] = None
    progress: Optional[float] = None
    stages: Optional[List[Stage]] = None
    batch_eecu_usage_seconds: Optional[float] = None


class Response(CamelCaseModel):
    type_info: str = Field(alias="@type")


class Task(CamelCaseModel):
    name: str
    metadata: TaskMetadata
    done: Optional[bool] = None
    response: Optional[Response] = None
    error: Optional[Any] = None

    @computed_field
    @property
    def id(self) -> str:
        """Extract the task ID from the name field.

        The name field has format: 'projects/{project}/operations/{task_id}'
        This property extracts just the {task_id} part.
        """
        if "/operations/" in self.name:
            return self.name.split("/operations/")[-1]
        return self.name


class TasksResponse(CamelCaseModel):
    # The Cloud API leaves the key out of a page that has no operations.
    operations: List[Task] = Field(default_factory=list)


# Same page size as ``ee.data.listOperations``.
_TASKLIST_PAGE_SIZE = 500


async def get_tasks_async(client: "EESession") -> TasksResponse:
    """List all the tasks of the session's project.

    Follows ``nextPageToken`` until the last page, so the result holds every
    task the Cloud API still lists.

    Returns:
        The tasks, in the order the Cloud API lists them.
    """
    url = "{earth_engine_api_url}/projects/{project}" + "/operations"
    params = {"pageSize": _TASKLIST_PAGE_SIZE}
    operations: List[Task] = []
    while True:
        response_data = await client.rest_call("GET", url, params=params)
        operations += TasksResponse.model_validate(response_data).operations
        page_token = response_data.get("nextPageToken")
        if not page_token:
            return TasksResponse(operations=operations)
        params = {"pageSize": _TASKLIST_PAGE_SIZE, "pageToken": page_token}


async def get_task_async(client: "EESession", task_id: str) -> Optional[Task]:
    """Search for the described task in the user Task list return None if
    nothing is found.

    Args:
        task_descripsion: the task description

    Returns:
        return the found task else None
    """
    url = "{earth_engine_api_url}/projects/{project}" + "/operations/" + task_id
    try:
        response_data = await client.rest_call("GET", url)
        task = Task.model_validate(response_data)
        return task
    except EERestException as e:
        if e.code == 404:
            logger.info(f"Task {task_id} not found")
            return None
    except Exception as e:
        logger.error(f"Error in get_task: {e}")
        raise e


async def get_task_by_name_async(
    client: "EESession", asset_name: str
) -> Optional[Task]:
    """Find a task by its description among all the tasks of the project.

    Args:
        asset_name: the task description to match.

    Returns:
        The first matching task in list order, or None if no task matches.
    """
    operations_response = await get_tasks_async(client)
    for task in operations_response.operations:
        if task.metadata.description == asset_name:
            return task
    return None


async def cancel_task_async(client: "EESession", task_id: str) -> None:
    """Request cancellation of a task.

    Earth Engine only accepts the request: the task stays in
    ``CANCEL_REQUESTED`` until it stops. ``EERestException`` is raised when
    Earth Engine refuses the cancel, for example for a finished task.

    Args:
        task_id: the task ID, as in ``Task.id``
    """
    url = "{earth_engine_api_url}/projects/{project}/operations/" + task_id + ":cancel"
    await client.rest_call("POST", url, data={})


# Backward compatibility aliases
async def get_tasks(*args, **kwargs):
    return await get_tasks_async(*args, **kwargs)


async def get_task(*args, **kwargs):
    return await get_task_async(*args, **kwargs)


async def get_task_by_name(*args, **kwargs):
    return await get_task_by_name_async(*args, **kwargs)


async def cancel_task(*args, **kwargs):
    return await cancel_task_async(*args, **kwargs)
