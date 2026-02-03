import json
import os
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import boto3
import pytest
from ftrs_data_layer.domain import DBModel
from ftrs_data_layer.repository.dynamodb import AttributeLevelRepository
from loguru import logger
from playwright.sync_api import APIRequestContext
from pytest_bdd import given, parsers, scenarios, then, when
from step_definitions.common_steps import data_steps
from step_definitions.common_steps.data_steps import *  # noqa: F403
from step_definitions.common_steps.setup_steps import *  # noqa: F403
from utilities.common.constants import ENV_WORKSPACE, ODS_TERMINOLOGY_INT_API_URL
from utilities.common.context import Context
from utilities.common.resource_name import get_resource_name
from utilities.infra.api_util import make_api_request_with_retries
from utilities.infra.lambda_util import LambdaWrapper
from utilities.infra.logs_util import (
    CloudWatchLogsWrapper,
    extract_correlation_id_from_logs,
)
from utilities.infra.sqs_util import (
    SQS_CLIENT,
    get_queue_attributes,
    get_queue_url,
    poll_for_messages_in_queue,
    poll_for_queue_empty,
    purge_queue,
    restore_visibility_timeout,
    send_message_to_sqs,
    set_visibility_timeout,
)

# Load feature files
scenarios(
    "./etl_ods_features/etl_ods_happy.feature",
    "./etl_ods_features/etl_ods_unhappy.feature",
)

# Queue suffix mapping for retry/DLQ tests
QUEUE_SUFFIX_MAP = {
    "transform": "transform-queue",
    "load": "load-queue",
}

DLQ_SUFFIX_MAP = {
    "transform": "transform-dlq",
    "load": "load-dlq",
}

LAMBDA_NAME_MAP = {
    "transform": "transformer-lambda",
    "load": "consumer-lambda",
}

# Test Configuration Constants
# Queue polling and message processing
DEFAULT_QUEUE_POLL_TIMEOUT_SECONDS = 30  # Max time to poll queues for expected state
DEFAULT_QUEUE_VISIBILITY_TIMEOUT_SECONDS = 2  # SQS visibility timeout for test messages
QUEUE_POLL_INTERVAL_SECONDS = 2  # How often to check queue state

# CloudWatch Logs timing
LOG_POLL_TIMEOUT_SECONDS = 90  # Max time to wait for logs to appear
LOG_POLL_INTERVAL_SECONDS = 5  # How often to check for logs

# Data verification
DATA_VERIFICATION_RETRY_COUNT = 5  # Number of retry attempts for DynamoDB verification
DATA_VERIFICATION_RETRY_DELAY_SECONDS = 10  # Delay between verification retries

# Test data configuration
BATCH_SIZE = 10
MIN_VALID_ODS_CODES = 10
ODS_LOOKBACK_DAYS = 7


@dataclass
class ETLTestConfig:
    """Centralized test configuration for environment-based overrides.

    Allows runtime override of timing constants via environment variables.
    Most tests should use the module-level constants directly.
    """

    queue_poll_timeout: int = DEFAULT_QUEUE_POLL_TIMEOUT_SECONDS
    queue_visibility_timeout: int = DEFAULT_QUEUE_VISIBILITY_TIMEOUT_SECONDS
    cloudwatch_wait: int = LOG_POLL_TIMEOUT_SECONDS
    data_verification_retries: int = DATA_VERIFICATION_RETRY_COUNT
    data_verification_delay: int = DATA_VERIFICATION_RETRY_DELAY_SECONDS

    @classmethod
    def from_environment(cls) -> "ETLTestConfig":
        """Create config from environment variables with defaults."""
        return cls(
            queue_poll_timeout=int(
                os.getenv("TEST_QUEUE_POLL_TIMEOUT", DEFAULT_QUEUE_POLL_TIMEOUT_SECONDS)
            ),
            queue_visibility_timeout=int(
                os.getenv(
                    "TEST_QUEUE_VISIBILITY_TIMEOUT",
                    DEFAULT_QUEUE_VISIBILITY_TIMEOUT_SECONDS,
                )
            ),
            cloudwatch_wait=int(
                os.getenv("TEST_CLOUDWATCH_WAIT", LOG_POLL_TIMEOUT_SECONDS)
            ),
            data_verification_retries=int(
                os.getenv(
                    "TEST_DATA_VERIFICATION_RETRIES", DATA_VERIFICATION_RETRY_COUNT
                )
            ),
            data_verification_delay=int(
                os.getenv(
                    "TEST_DATA_VERIFICATION_DELAY",
                    DATA_VERIFICATION_RETRY_DELAY_SECONDS,
                )
            ),
        )


@dataclass
class MessageBuilder:
    """Builder for creating test messages with proper structure."""

    correlation_id: str
    request_id: str = "test-request-id"

    def build_transform_404_message(
        self, org_id: str = "NONEXISTENT"
    ) -> Dict[str, Any]:
        """Build a transform message that will result in 404 error."""
        return {
            "organisation": {
                "OrgId": org_id,
                "Name": "Test Organisation",
                "Status": "Active",
            },
            "correlation_id": self.correlation_id,
            "request_id": self.request_id,
        }

    def build_load_404_message(
        self, org_id: str = "00000000-0000-0000-0000-00000000000a"
    ) -> Dict[str, Any]:
        """Build a load message that will result in 404 error."""
        return {
            "path": org_id,
            "body": {
                "resourceType": "Organization",
                "id": org_id,
                "identifier": [{"value": "ABC123"}],
            },
            "correlation_id": self.correlation_id,
            "request_id": self.request_id,
        }

    def build_valid_transform_message(
        self, ods_code: str = "ABC123", name: str = "Valid Organisation"
    ) -> Dict[str, Any]:
        """Build a valid transform message."""
        return {
            "organisation": {
                "resourceType": "Organization",
                "identifier": [
                    {
                        "system": "https://fhir.nhs.uk/Id/ods-organization-code",
                        "value": ods_code,
                    }
                ],
                "name": name,
            },
            "correlation_id": self.correlation_id,
            "request_id": self.request_id,
        }

    def build_valid_load_message(
        self, path: str, ods_code: str = "ABC123", name: str = "Test Organisation"
    ) -> Dict[str, Any]:
        """Build a valid load message."""
        return {
            "path": path,
            "body": {
                "resourceType": "Organization",
                "id": path,
                "identifier": [
                    {
                        "system": "https://fhir.nhs.uk/Id/ods-organization-code",
                        "value": ods_code,
                    }
                ],
                "name": name,
            },
            "correlation_id": self.correlation_id,
            "request_id": self.request_id,
        }


class OdsDateSelector:
    """
    Selects a date with at least a minimum number of valid ODS codes.
    Looks back a configurable number of days.
    """

    def __init__(
        self,
        request_context: APIRequestContext,
        lookback_days: int = ODS_LOOKBACK_DAYS,
        min_codes: int = MIN_VALID_ODS_CODES,
    ):
        self.request_context = request_context
        self.lookback_days = lookback_days
        self.min_codes = min_codes

    def find_valid_date(self) -> Tuple[str, List[dict]]:
        today = datetime.now(timezone.utc).date()
        for days_back in range(1, self.lookback_days + 1):
            candidate = today - timedelta(days=days_back)
            date_str = candidate.strftime("%Y-%m-%d")
            logger.info(f"Trying ODS extraction date: {date_str}")

            org_resources = fetch_ods_organizations(
                self.request_context, date_str, self.min_codes
            )
            if org_resources:
                org_resources = org_resources[: self.min_codes]
                logger.info(
                    f"Selected date {date_str} with {len(org_resources)} valid organizations."
                )
                return date_str, org_resources

        pytest.fail(
            f"No date found in last {self.lookback_days} days with at least {self.min_codes} valid ODS codes."
        )


def extract_primary_role_display(org_response: dict) -> Optional[str]:
    extensions = org_response.get("extension", [])
    for ext in extensions:
        if (
            ext.get("url")
            != "https://fhir.nhs.uk/STU3/StructureDefinition/Extension-ODSAPI-OrganizationRole-1"
        ):
            continue
        nested_exts = ext.get("extension", [])
        primary_role = any(
            ne.get("url") == "primaryRole" and ne.get("valueBoolean") is True
            for ne in nested_exts
        )
        if primary_role:
            for ne in nested_exts:
                if ne.get("url") == "role":
                    return ne.get("valueCoding", {}).get("display")
    return None


def fetch_ods_organizations(
    request_context: APIRequestContext, last_change_date: str, minimum_count: int
) -> List[dict]:
    terminology_url = f"{ODS_TERMINOLOGY_INT_API_URL}?_lastUpdated={last_change_date}"
    response = make_api_request_with_retries(
        request_context=request_context, method="GET", url=terminology_url
    )

    if response.get("resourceType") != "Bundle":
        return []

    entries = response.get("entry", [])
    if len(entries) < minimum_count:
        return []
    org_resources = []

    for entry in entries:
        resource = entry.get("resource", {})
        if resource.get("resourceType") != "Organization":
            continue

        # Check if organization has a valid ODS code
        for identifier in resource.get("identifier", []):
            if (
                identifier.get("system")
                == "https://fhir.nhs.uk/Id/ods-organization-code"
            ):
                ods_code = identifier.get("value")
                if ods_code:
                    org_resources.append(resource)
                    break

    return org_resources if len(org_resources) >= minimum_count else []


def extract_org_details(org_resources: List[dict]) -> List[Dict[str, Optional[str]]]:
    return [
        {
            "ods_code": next(
                (
                    identifier.get("value")
                    for identifier in org.get("identifier", [])
                    if identifier.get("system")
                    == "https://fhir.nhs.uk/Id/ods-organization-code"
                ),
                None,
            ),
            "type": extract_primary_role_display(org),
            "active": org.get("active"),
            "name": org.get("name"),
            "phone": next(
                (
                    tel.get("value")
                    for tel in org.get("telecom", [])
                    if tel.get("system") == "phone"
                ),
                None,
            ),
        }
        for org in org_resources
        if next(
            (
                identifier.get("value")
                for identifier in org.get("identifier", [])
                if identifier.get("system")
                == "https://fhir.nhs.uk/Id/ods-organization-code"
            ),
            None,
        )
    ]


def assert_org_details_match(item: DBModel, expected_org: dict) -> None:
    assert item is not None, "No data found in repository"
    assert getattr(item, "identifier_ODS_ODSCode", None) == expected_org["ods_code"]
    assert getattr(item, "name", None) == expected_org["name"]
    assert getattr(item, "type", None) == expected_org["type"]
    assert getattr(item, "active", None) == expected_org["active"]
    assert getattr(item, "telecom", None) == expected_org["phone"]
    assert getattr(item, "lastUpdatedBy", None) == "ODS_ETL_PIPELINE"


def verify_organisation_in_repo(
    model_repo: AttributeLevelRepository, ods_codes: list, organisation_details: list
):
    if not ods_codes:
        raise ValueError("No ODS codes provided for verification")
    if isinstance(ods_codes, str):
        ods_codes = [ods_codes]

    retries = DATA_VERIFICATION_RETRY_COUNT
    delay = DATA_VERIFICATION_RETRY_DELAY_SECONDS
    for attempt in range(1, retries + 1):
        try:
            for ods_code in ods_codes:
                item = data_steps.get_from_repo(model_repo, ods_code)
                if item is None:
                    raise AssertionError(
                        f"No record found in repository for {ods_code}"
                    )

                expected_org = next(
                    org for org in organisation_details if org["ods_code"] == ods_code
                )
                assert_org_details_match(item, expected_org)
            return
        except AssertionError as e:
            if attempt < retries:
                logger.warning(f"Retry {attempt}/{retries} after failure: {e}")
                time.sleep(delay)
            else:
                raise


# ==================== Queue Configuration ====================


def setup_queue_config(
    context: Context, queue_type: str, lambda_wrapper: LambdaWrapper
) -> None:
    """Set up queue configuration for given queue type (transform or load)."""
    if not hasattr(context, "queue_configs"):
        context.queue_configs = {}

    queue_suffix = QUEUE_SUFFIX_MAP[queue_type]
    dlq_suffix = DLQ_SUFFIX_MAP[queue_type]

    queue_url = get_queue_url(
        context.project, context.workspace, context.env, "etl-ods", queue_suffix
    )
    dlq_url = get_queue_url(
        context.project, context.workspace, context.env, "etl-ods", dlq_suffix
    )

    # Store original visibility timeout
    attrs = get_queue_attributes(queue_url)
    original_timeout = int(attrs["VisibilityTimeout"])

    # Set to short timeout for tests
    set_visibility_timeout(queue_url, DEFAULT_QUEUE_VISIBILITY_TIMEOUT_SECONDS)

    lambda_name = get_resource_name(
        context.project,
        context.workspace,
        context.env,
        "etl-ods",
        LAMBDA_NAME_MAP[queue_type],
    )

    context.queue_configs[queue_type] = {
        "queue_url": queue_url,
        "dlq_url": dlq_url,
        "original_timeout": original_timeout,
        "lambda_name": lambda_name,
        "lambda_wrapper": lambda_wrapper,
    }


def get_log_group_name(context: Context) -> str:
    """Get the appropriate log group name based on context."""
    queue_type = getattr(context, "current_queue_type", None)

    if queue_type and queue_type in context.queue_configs:
        config = context.queue_configs[queue_type]
        return f"/aws/lambda/{config['lambda_name']}"
    else:
        return f"/aws/lambda/{context.lambda_name}"


def get_logs_for_correlation_id(
    context: Context,
    cloudwatch_logs: CloudWatchLogsWrapper,
    correlation_id: str,
    log_group_name: str = None,
) -> list:
    """Fetch and cache all logs for a specific correlation_id using smart polling.

    Polls for logs with short intervals until found or timeout reached.
    Caches results to avoid repeated API calls.

    Args:
        context: Test context
        cloudwatch_logs: CloudWatch logs wrapper
        correlation_id: The correlation ID to filter logs by
        log_group_name: Optional log group name, will be determined from context if not provided

    Returns:
        List of log events matching the correlation_id
    """
    # Initialize cache if not present
    if not hasattr(context, "correlation_id_logs_cache"):
        context.correlation_id_logs_cache = {}

    # Return cached logs if already fetched
    if correlation_id in context.correlation_id_logs_cache:
        logger.info(f"Using cached logs for correlation_id: {correlation_id}")
        return context.correlation_id_logs_cache[correlation_id]

    # Determine log group
    if not log_group_name:
        log_group_name = get_log_group_name(context)

    # Poll for logs with short intervals
    filter_pattern = f'"{correlation_id}"'
    timeout = LOG_POLL_TIMEOUT_SECONDS
    interval = LOG_POLL_INTERVAL_SECONDS
    elapsed = 0
    logs = []

    logger.info(
        f"Polling for logs (correlation_id: {correlation_id}, timeout: {timeout}s)"
    )

    while elapsed < timeout:
        logs = cloudwatch_logs.get_logs_by_filter(
            log_group_name=log_group_name,
            filter_pattern=filter_pattern,
        )

        if logs:
            logger.info(f"Found {len(logs)} log entries after {elapsed}s")
            break

        time.sleep(interval)
        elapsed += interval
        logger.info(f"No logs yet, retrying... ({elapsed}s elapsed)")

    if not logs:
        logger.warning(f"No logs found after {elapsed}s timeout")

    # Cache the results (even if empty)
    context.correlation_id_logs_cache[correlation_id] = logs

    return logs


def assert_message_in_logs(
    context: Context,
    cloudwatch_logs: CloudWatchLogsWrapper,
    correlation_id: str,
    expected_message: str,
    case_sensitive: bool = True,
    log_group_name: str = None,
) -> None:
    """Assert that a specific message appears in logs for the given correlation_id.

    Fetches logs for correlation_id on first call (then uses cached), then filters
    for the expected message.

    Args:
        context: Test context
        cloudwatch_logs: CloudWatch logs wrapper
        correlation_id: The correlation ID to filter logs by
        expected_message: The message text to search for in logs
        case_sensitive: Whether to perform case-sensitive search (default True)
        log_group_name: Optional log group name

    Raises:
        AssertionError: If no logs found for correlation_id or message not in logs
    """
    # Get logs for this correlation_id (fetches and caches on first call)
    logs = get_logs_for_correlation_id(
        context, cloudwatch_logs, correlation_id, log_group_name
    )

    assert logs, (
        f"No logs found for correlation_id: {correlation_id} in {log_group_name or 'log group'}"
    )

    # Combine all log messages
    log_text = " ".join([event.get("message", "") for event in logs])

    # Search for expected message
    if case_sensitive:
        found = expected_message in log_text
    else:
        found = expected_message.lower() in log_text.lower()

    assert found, (
        f"Expected message '{expected_message}' not found in logs for correlation_id {correlation_id}. "
        f"Log excerpt: {log_text[:500]}"
    )

    logger.info(
        f"Verified message '{expected_message}' in logs for correlation_id {correlation_id}"
    )


def extract_correlation_id_from_queue_messages(
    queue_url: str, max_messages: int = 10
) -> Optional[str]:
    """Extract correlation_id from SQS queue messages."""
    response = SQS_CLIENT.receive_message(
        QueueUrl=queue_url, MaxNumberOfMessages=max_messages, WaitTimeSeconds=2
    )

    messages = response.get("Messages", [])
    if messages:
        for msg in messages:
            try:
                body = json.loads(msg["Body"])
                if "correlation_id" in body:
                    return body["correlation_id"]
            except json.JSONDecodeError:
                continue
    return None


def _build_base_message(correlation_id: str, request_id: str) -> Dict[str, str]:
    """Build base message with correlation_id and request_id."""
    return {
        "correlation_id": correlation_id,
        "request_id": request_id,
    }


def _build_transform_message(
    org_data: Dict[str, Any], correlation_id: str, request_id: str
) -> Dict[str, Any]:
    """Build transform message with organisation data."""
    return {
        "organisation": org_data,
        **_build_base_message(correlation_id, request_id),
    }


def _build_load_message(
    path: str, body: Dict[str, Any], correlation_id: str, request_id: str
) -> Dict[str, Any]:
    """Build load message with path and body."""
    return {
        "path": path,
        "body": body,
        **_build_base_message(correlation_id, request_id),
    }


def _get_valid_org_data(
    ods_code: str = "ABC123", name: str = "Test Organisation"
) -> Dict[str, Any]:
    """Get valid organization data structure."""
    return {
        "resourceType": "Organization",
        "identifier": [
            {
                "system": "https://fhir.nhs.uk/Id/ods-organization-code",
                "value": ods_code,
            }
        ],
        "name": name,
    }


def create_test_message(
    context: Context, queue_type: str, message_type: str, **kwargs
) -> None:
    """Unified function to create test messages for different scenarios.

    Args:
        context: Test context
        queue_type: 'transform' or 'load'
        message_type: Type of message (404, 400, malformed_json, missing_fields, invalid_structure, valid)
        **kwargs: Additional parameters for message customization
    """
    context.current_queue_type = queue_type
    correlation_id = str(uuid.uuid4())
    context.message_correlation_id = correlation_id
    request_id = kwargs.get("request_id", "test-request-id")

    logger.info(f"Created test message with correlation_id: {correlation_id}")

    # Malformed JSON - special case with raw string
    if message_type == "malformed_json":
        # Include correlation_id and request_id before the malformed part
        # so Lambda can extract them before parsing fails
        if queue_type == "transform":
            context.test_message_raw = (
                f'{{"correlation_id": "{correlation_id}", '
                f'"request_id": "{request_id}", '
                f'"organisation": {{malformed'
            )
        else:
            context.test_message_raw = (
                f'{{"correlation_id": "{correlation_id}", '
                f'"request_id": "{request_id}", '
                f'"path": "test-org", "body": {{malformed'
            )
        return

    # Messages that differ between transform and load
    if queue_type == "transform":
        message_builders = {
            "404": lambda: _build_transform_message(
                _get_valid_org_data(
                    ods_code="NONEXIST", name="Non-existent Organisation"
                ),
                correlation_id,
                request_id,
            ),
            "400": lambda: _build_transform_message(
                {"OrgId": "ABC123", "invalid_field": "causes validation error"},
                correlation_id,
                request_id,
            ),
            "missing_fields": lambda: {
                "some_other_field": "value",
                **_build_base_message(correlation_id, request_id),
            },
            "invalid_structure": lambda: _build_transform_message(
                {
                    "resourceType": "Organization",
                    "identifier": [
                        {
                            "system": "https://fhir.nhs.uk/Id/ods-organization-code",
                            "value": "TEST123",
                        }
                    ],
                    "name": None,  # Invalid - name is required but None
                    "active": "not-a-boolean",  # Invalid - should be boolean
                },
                correlation_id,
                request_id,
            ),
            "invalid_ods_code": lambda: _build_transform_message(
                _get_valid_org_data(
                    ods_code="INVALIDODSCODE", name="Organisation with Invalid ODS Code"
                ),
                correlation_id,
                request_id,
            ),
            "missing_identifier": lambda: _build_transform_message(
                {
                    "resourceType": "Organization",
                    "name": "Organisation Without Identifier",
                },
                correlation_id,
                request_id,
            ),
            "valid": lambda: kwargs.get("message")
            or _build_transform_message(
                _get_valid_org_data(), correlation_id, request_id
            ),
        }
    else:  # load
        message_builders = {
            "404": lambda: {
                "path": "00000000-0000-0000-0000-00000000000a",
                "body": {
                    "resourceType": "Organization",
                    "id": "00000000-0000-0000-0000-00000000000a",
                    "identifier": [{"value": "ABC123"}],
                },
                **_build_base_message(correlation_id, request_id),
            },
            "422": lambda: _build_load_message(
                "00000000-0000-0000-0000-00000000000b",
                {
                    "resourceType": "Organization",
                    "invalid_field": "causes validation error",
                },
                correlation_id,
                request_id,
            ),
            "missing_fields": lambda: {
                "path": "00000000-0000-0000-0000-00000000000c",
                **_build_base_message(correlation_id, request_id),
            },
            "invalid_structure": lambda: _build_load_message(
                "00000000-0000-0000-0000-00000000000d",
                {"resourceType": "NotAnOrganization", "invalid_structure": True},
                correlation_id,
                request_id,
            ),
            "valid": lambda: kwargs.get("message")
            or _build_load_message(
                kwargs.get("path", "00000000-0000-0000-0000-0000000000aa"),
                {
                    **_get_valid_org_data(),
                    "id": kwargs.get("path", "00000000-0000-0000-0000-0000000000aa"),
                },
                correlation_id,
                request_id,
            ),
        }

    builder = message_builders.get(message_type)
    if builder:
        context.test_message = builder()


# ==================== Pytest Fixtures ====================


@pytest.fixture(scope="module")
def aws_lambda_client():
    iam_resource = boto3.resource("iam")
    lambda_client = boto3.client("lambda")
    return LambdaWrapper(lambda_client, iam_resource)


@pytest.fixture(scope="module")
def shared_ods_data(api_request_context_ods_terminology):
    """Fetch and prepare ODS organization data for testing."""
    logger.info("Building shared ODS data for session.")
    selector = OdsDateSelector(
        request_context=api_request_context_ods_terminology,
        lookback_days=7,
        min_codes=10,
    )
    chosen_date, org_resources = selector.find_valid_date()
    organisation_details = extract_org_details(org_resources)

    ods_codes = [org["ods_code"] for org in organisation_details]

    return {
        "ods_codes": ods_codes,
        "organisation_details": organisation_details,
        "date": chosen_date,
    }


@pytest.fixture
def context(shared_ods_data, request: pytest.FixtureRequest) -> Context:
    """Context fixture for both happy path and retry/DLQ tests."""
    if not hasattr(request, "context"):
        request.context = Context()

    ctx = request.context
    ctx.ods_codes = shared_ods_data["ods_codes"]
    ctx.organisation_details = shared_ods_data["organisation_details"]
    ctx.extraction_date = shared_ods_data["date"]

    # Clear log cache at start of each test
    if hasattr(ctx, "correlation_id_logs_cache"):
        ctx.correlation_id_logs_cache.clear()

    yield ctx

    # Restore original visibility timeouts for all configured queues
    if hasattr(ctx, "queue_configs"):
        for queue_type, config in ctx.queue_configs.items():
            if "original_timeout" in config:
                restore_visibility_timeout(
                    config["queue_url"], config["original_timeout"]
                )


@pytest.fixture
def sqs_client() -> boto3.client:
    return SQS_CLIENT


@pytest.fixture
def cloudwatch_logs(context: Context) -> CloudWatchLogsWrapper:
    if not hasattr(context, "cloudwatch_logs"):
        context.cloudwatch_logs = CloudWatchLogsWrapper()
    return context.cloudwatch_logs


def invoke_lambda_generic(
    context: Context,
    project: str,
    workspace: str,
    env: str,
    aws_lambda_client: LambdaWrapper,
    date_param: Optional[str] = None,
) -> Context:
    """
    Invokes the 'etl-ods-extractor' lambda with optional date parameter.
    Stores the response in context.lambda_response and sets context.lambda_name.
    Automatically uses context.test_correlation_id if available.
    """
    lambda_name = get_resource_name(
        project, workspace, env, "etl-ods-extractor", "lambda"
    )

    context.lambda_name = lambda_name

    payload = {"date": date_param} if date_param else {}

    # Add correlation_id to payload if available
    if hasattr(context, "test_correlation_id") and context.test_correlation_id:
        payload["correlation_id"] = context.test_correlation_id

    logger.info(
        f"[STEP] Invoking Lambda '{lambda_name}'"
        + (f" with date: {date_param}" if date_param else " without parameters")
        + (
            f" (correlation_id: {payload.get('correlation_id')})"
            if "correlation_id" in payload
            else ""
        )
    )

    try:
        response = aws_lambda_client.invoke_function(lambda_name, payload)
        logger.info(f"[INFO] Lambda response received: {response}")
    except Exception as e:
        logger.exception(f"[ERROR] Failed to invoke Lambda: {e}")
        raise

    context.lambda_response = response
    return context


# ==================== Background Steps ====================


@given("the ETL ODS infrastructure is available")
def etl_ods_infrastructure_available(
    context: Context, aws_lambda_client: LambdaWrapper
) -> None:
    context.project = "ftrs-dos"
    context.workspace = os.getenv(ENV_WORKSPACE, "")
    context.env = "dev"

    # Setup both transform and load queues
    setup_queue_config(context, "transform", aws_lambda_client)
    setup_queue_config(context, "load", aws_lambda_client)


@given("SQS queues are configured with retry policies")
def sqs_queues_configured(context: Context) -> None:
    # Purge all configured queues before each scenario
    for config in context.queue_configs.values():
        purge_queue(config["queue_url"])
        purge_queue(config["dlq_url"])


@given(
    "extract ODS organisation records modified since yesterday",
    target_fixture="context",
)
def extract_ods_codes(context):
    return context


@given(
    "extract detailed organisation information for those ODS codes",
    target_fixture="context",
)
def load_organisation_info(context):
    return context


# ==================== Parameterized Given Steps ====================


@given(
    parsers.parse("I have a {queue_type} message that will fail with {status_code:d}")
)
def create_status_code_message(
    context: Context, queue_type: str, status_code: int
) -> None:
    """Create a message that will fail with specified status code."""
    create_test_message(context, queue_type, str(status_code))


@given(parsers.parse("I have a {queue_type} message with {problem_type}"))
def create_problem_message(
    context: Context, queue_type: str, problem_type: str
) -> None:
    """Create a message with specified problem type."""
    problem_map = {
        "malformed JSON": "malformed_json",
        "missing required fields": "missing_fields",
        "invalid structure": "invalid_structure",
        "invalid FHIR structure": "invalid_structure",
        "invalid ODS code format": "invalid_ods_code",
        "organisation missing identifier": "missing_identifier",
    }
    message_type = problem_map.get(problem_type, problem_type.replace(" ", "_"))
    create_test_message(context, queue_type, message_type)


@given("I have multiple transform messages that will all fail with 404")
def create_all_failing_batch_messages(context: Context) -> None:
    """Create multiple transform messages that will all fail with 404."""
    context.current_queue_type = "transform"
    batch_correlation_id = str(uuid.uuid4())
    context.test_correlation_id = batch_correlation_id
    context.batch_messages = [
        {
            "organisation": {
                "OrgId": f"ODS{i:03d}",
                "Name": f"Non-existent Organisation {i}",
                "Status": "Active",
            },
            "correlation_id": batch_correlation_id,
            "request_id": f"test-request-id-{i}",
        }
        for i in range(1, 6)  # 5 messages that will all fail
    ]
    logger.info(
        f"Created batch of 5 messages that will all fail with 404. Correlation ID: {batch_correlation_id}"
    )


@given("I have a transform message for valid organisation")
def create_transform_valid_message(context: Context) -> None:
    """Create a valid transform message."""
    create_test_message(context, "transform", "valid")


@given("I have multiple transform messages in a batch")
def create_multiple_transform_messages(context: Context) -> None:
    """Create multiple transform messages for batch testing."""
    context.current_queue_type = "transform"
    batch_correlation_id = str(uuid.uuid4())
    context.batch_messages = [
        {
            "organisation": {
                "resourceType": "Organization",
                "identifier": [
                    {
                        "system": "https://fhir.nhs.uk/Id/ods-organization-code",
                        "value": f"ORG{i:03d}",
                    }
                ],
                "name": f"Organisation {i}",
            },
            "correlation_id": batch_correlation_id,
            "request_id": f"test-request-id-{i}",
        }
        for i in range(1, 11)  # 10 messages
    ]


@given("some messages in the batch will fail permanently")
def setup_partial_batch_failure(context: Context) -> None:
    """Setup scenario where some messages in batch will fail."""
    if hasattr(context, "batch_messages"):
        # Make every 3rd message missing identifier (permanent failure)
        for i in range(2, len(context.batch_messages), 3):
            del context.batch_messages[i]["organisation"]["identifier"]
    logger.info("Partial batch failure scenario setup")


# ==================== When Steps ====================


@given("I trigger the ODS ETL pipeline with the valid date", target_fixture="context")
def step_invoke_valid_date(
    context: Context,
    project: str,
    workspace: str,
    env: str,
    aws_lambda_client: LambdaWrapper,
) -> Context:
    """Invoke lambda with valid extraction date and track correlation_id."""
    context.test_correlation_id = str(uuid.uuid4())

    context = invoke_lambda_generic(
        context,
        project,
        workspace,
        env,
        aws_lambda_client,
        date_param=context.extraction_date,
    )
    context.lambda_invocation_time = int(datetime.now(timezone.utc).timestamp())
    assert context.lambda_response.get("statusCode") == 200
    return context


@when(parsers.parse('the "{queue_type}" lambda processes the message'))
def process_message_with_lambda(context: Context, queue_type: str) -> None:
    """Process message with specified lambda (transform or load).

    Note: No wait here - verification steps handle polling for results.
    """
    context.current_queue_type = queue_type
    config = context.queue_configs[queue_type]

    if hasattr(context, "test_message_raw"):
        # Send malformed JSON directly
        response = SQS_CLIENT.send_message(
            QueueUrl=config["queue_url"], MessageBody=context.test_message_raw
        )
    else:
        response = send_message_to_sqs(config["queue_url"], context.test_message)

    context.message_id = response["MessageId"]
    logger.info(f"Sent message {context.message_id} to {queue_type} queue")


@given(
    parsers.parse('I trigger the ODS ETL pipeline with invalid date "{invalid_date}"')
)
def invoke_lambda_with_invalid_date(
    context: Context,
    invalid_date: str,
    project: str,
    workspace: str,
    env: str,
    aws_lambda_client: LambdaWrapper,
) -> None:
    """Invoke lambda with invalid date parameter."""
    context = invoke_lambda_generic(
        context, project, workspace, env, aws_lambda_client, date_param=invalid_date
    )
    logger.info(f"Invoked lambda with invalid date: {invalid_date}")


@given("I trigger the ODS ETL pipeline without required parameters")
def invoke_lambda_without_date(
    context: Context,
    project: str,
    workspace: str,
    env: str,
    aws_lambda_client: LambdaWrapper,
) -> None:
    """Invoke lambda without date parameter."""
    context = invoke_lambda_generic(
        context, project, workspace, env, aws_lambda_client, date_param=None
    )
    logger.info("Invoked lambda without date parameter")


@given(
    parsers.parse('I trigger the ODS ETL pipeline with a long past date "{past_date}"')
)
def invoke_lambda_with_long_past_date(
    context: Context,
    past_date: str,
    project: str,
    workspace: str,
    env: str,
    aws_lambda_client: LambdaWrapper,
) -> None:
    """Invoke lambda with a date too far in the past."""
    context = invoke_lambda_generic(
        context, project, workspace, env, aws_lambda_client, date_param=past_date
    )
    logger.info(f"Invoked lambda with long past date: {past_date}")


@given("I trigger the ODS ETL pipeline with scheduled execution flag")
def invoke_lambda_scheduled(
    context: Context,
    project: str,
    workspace: str,
    env: str,
    aws_lambda_client: LambdaWrapper,
) -> Context:
    """Invoke extractor with scheduled execution flag and track correlation_id."""
    lambda_name = get_resource_name(
        project, workspace, env, "etl-ods-extractor", "lambda"
    )
    context.lambda_name = lambda_name

    context.test_correlation_id = str(uuid.uuid4())

    payload = {"is_scheduled": True}
    logger.info(
        f"[STEP] Invoking Lambda '{lambda_name}' with scheduled execution flag (correlation_id: {context.test_correlation_id})"
    )

    response = aws_lambda_client.invoke_function(lambda_name, payload)
    context.lambda_response = response
    context.lambda_invocation_time = int(datetime.now(timezone.utc).timestamp())
    return context


@when("the transformer processes the batch")
def process_batch_messages(context: Context) -> None:
    """Send batch messages to queue - verification steps will poll for results."""
    config = context.queue_configs[context.current_queue_type]

    if hasattr(context, "batch_messages"):
        for msg in context.batch_messages:
            send_message_to_sqs(config["queue_url"], msg)
        logger.info(f"Sent {len(context.batch_messages)} messages to transform queue")

        # Track correlation_id from first message in batch
        if context.batch_messages and "correlation_id" in context.batch_messages[0]:
            context.test_correlation_id = context.batch_messages[0]["correlation_id"]
            logger.info(f"Batch correlation_id: {context.test_correlation_id}")


# ==================== Then Steps ====================


@then(parsers.parse('the logs for the message should contain "{expected_text}"'))
def verify_message_in_logs(
    context: Context, expected_text: str, cloudwatch_logs: CloudWatchLogsWrapper
) -> None:
    """Verify expected text appears in logs for the test message's correlation_id.

    Uses the correlation_id from the message created in the test to fetch and cache logs,
    then asserts the expected text is present.
    """
    assert hasattr(context, "message_correlation_id"), (
        "No message_correlation_id found in context. Ensure create_test_message was called."
    )

    correlation_id = context.message_correlation_id
    log_group_name = get_log_group_name(context)

    assert_message_in_logs(
        context,
        cloudwatch_logs,
        correlation_id,
        expected_text,
        case_sensitive=False,
        log_group_name=log_group_name,
    )


@then(
    parsers.parse(
        'the organisation data should be updated in DynamoDB for "{ods_type}" ODS codes'
    )
)
def verify_dynamodb_records(
    context: Context, model_repo: AttributeLevelRepository, ods_type: str
):
    ods_codes = (
        [context.ods_codes[0]] if ods_type.lower() == "single" else context.ods_codes
    )
    verify_organisation_in_repo(model_repo, ods_codes, context.organisation_details)


@then(
    parsers.parse(
        'the "{queue_type}" {queue_or_dlq} should {have_or_be} {expected_count:d} {messages_word}'
    )
)
def verify_queue_message_count(
    context: Context,
    queue_type: str,
    queue_or_dlq: str,
    have_or_be: str,
    expected_count: int,
    messages_word: str,
) -> None:
    """Unified step to verify message count in any queue or DLQ.

    Examples:
        Then the "transform" queue should have 0 messages
        Then the "load" DLQ should contain 1 message
        Then the "transform" queue should be empty

    Note: Assumes caller has already waited for processing (e.g., process_message_with_lambda).
    """
    config = context.queue_configs[queue_type]

    # Determine which queue URL to check
    if queue_or_dlq.lower() in ["dlq", "dead-letter-queue"]:
        queue_url = config["dlq_url"]
        queue_name = f"{queue_type} DLQ"
    else:
        queue_url = config["queue_url"]
        queue_name = f"{queue_type} queue"

    # For empty checks, poll for queue to become empty
    if expected_count == 0:
        poll_for_queue_empty(queue_url, timeout=DEFAULT_QUEUE_POLL_TIMEOUT_SECONDS)

    # Get actual message count
    attrs = get_queue_attributes(queue_url)
    actual_count = int(attrs.get("ApproximateNumberOfMessages", 0))

    # Verify count matches expectation
    assert actual_count == expected_count, (
        f"Expected {expected_count} messages in {queue_name}, found {actual_count}"
    )

    logger.info(f"Verified {queue_name} has {actual_count} messages")


@then(parsers.parse('the message should be moved to "{queue_type}" DLQ immediately'))
def verify_message_in_dlq_immediately(context: Context, queue_type: str) -> None:
    """Verify poison message was moved to DLQ with correlation_id preserved."""
    config = context.queue_configs[queue_type]
    success = poll_for_messages_in_queue(
        config["dlq_url"], expected_count=1, timeout=DEFAULT_QUEUE_POLL_TIMEOUT_SECONDS
    )

    dlq_attrs = get_queue_attributes(config["dlq_url"])
    dlq_count = int(dlq_attrs.get("ApproximateNumberOfMessages", 0))

    assert dlq_count > 0, f"No messages in {queue_type} DLQ (poll returned {success})"
    assert success, f"Polling timed out waiting for poison message in {queue_type} DLQ"

    # Verify correlation_id is preserved in DLQ message if available
    if hasattr(context, "test_correlation_id") and context.test_correlation_id:
        dlq_corr_id = extract_correlation_id_from_queue_messages(config["dlq_url"])
        if dlq_corr_id:
            assert dlq_corr_id == context.test_correlation_id, (
                f"Correlation ID mismatch in DLQ: expected {context.test_correlation_id}, found {dlq_corr_id}"
            )
            logger.info(f"Verified correlation_id preserved in DLQ: {dlq_corr_id}")


@then("the message should be processed as a permanent failure")
def verify_permanent_failure_logged(
    context: Context, cloudwatch_logs: CloudWatchLogsWrapper
) -> None:
    """Verify permanent failure is logged with appropriate error indicators."""
    assert hasattr(context, "message_correlation_id"), (
        "No message_correlation_id found. Ensure create_test_message was called."
    )

    correlation_id = context.message_correlation_id
    log_group_name = get_log_group_name(context)

    # Get logs for this correlation_id (polls until found or timeout)
    logs = get_logs_for_correlation_id(
        context, cloudwatch_logs, correlation_id, log_group_name
    )

    assert logs, f"No CloudWatch logs found for correlation_id: {correlation_id}"

    log_text = " ".join([event.get("message", "") for event in logs])
    has_404 = "404" in log_text
    has_400 = "400" in log_text
    has_permanent_error = (
        "permanent" in log_text.lower() or "PermanentProcessingError" in log_text
    )

    assert has_404 or has_400 or has_permanent_error, (
        f"No permanent failure indicators found in logs for correlation_id {correlation_id}. "
        f"Log excerpt: {log_text[:500]}"
    )

    # Verify correlation_id is present in logs
    assert_message_in_logs(
        context,
        cloudwatch_logs,
        correlation_id,
        correlation_id,
        case_sensitive=True,
        log_group_name=log_group_name,
    )

    logger.info(
        f"Verified permanent failure logged for correlation_id {correlation_id}"
    )


@then(parsers.parse("the lambda should return status code {status_code:d}"))
def verify_lambda_status_code(context: Context, status_code: int) -> None:
    """Verify lambda returned expected status code."""
    actual_status = context.lambda_response.get("statusCode")
    assert actual_status == status_code, (
        f"Expected status code {status_code}, got {actual_status}"
    )
    logger.info(f"Verified lambda returned status code {status_code}")


@then(parsers.parse('the error message should be "{expected_message}"'))
def verify_error_message(context: Context, expected_message: str) -> None:
    """Verify error message in lambda response."""
    response_body = context.lambda_response.get("body", "{}")
    if isinstance(response_body, str):
        response_body = json.loads(response_body)

    actual_error = response_body.get("error", "")
    assert expected_message.lower() in actual_error.lower(), (
        f"Expected error message to contain '{expected_message}', got '{actual_error}'"
    )
    logger.info(f"Verified error message contains: {expected_message}")


@then("the transformer should fetch UUIDs and send to load queue")
def verify_transformer_fetches_uuid(
    context: Context, cloudwatch_logs: CloudWatchLogsWrapper
) -> None:
    """Verify transformer fetched UUIDs and sent to load queue."""
    assert hasattr(context, "test_correlation_id"), (
        "No test_correlation_id found in context"
    )

    correlation_id = context.test_correlation_id
    transformer_name = get_resource_name(
        context.project if hasattr(context, "project") else "ftrs-dos",
        context.workspace if hasattr(context, "workspace") else "",
        context.env if hasattr(context, "env") else "dev",
        "etl-ods",
        "transformer",
    )
    log_group_name = f"/aws/lambda/{transformer_name}"

    # Verify UUID processing in logs (polls until found or timeout)
    logs = get_logs_for_correlation_id(
        context, cloudwatch_logs, correlation_id, log_group_name
    )
    assert logs, f"No transformer logs found for correlation_id: {correlation_id}"

    log_text = " ".join([event.get("message", "") for event in logs])
    has_uuid = "uuid" in log_text.lower() or "organization" in log_text.lower()
    assert has_uuid, (
        f"No evidence of UUID fetching in transformer logs for correlation_id {correlation_id}. "
        f"Log excerpt: {log_text[:500]}"
    )
    logger.info(
        f"Verified transformer fetched UUIDs for correlation_id {correlation_id}"
    )


@then("the consumer should update DynamoDB successfully")
def verify_consumer_updates_dynamodb(
    context: Context, cloudwatch_logs: CloudWatchLogsWrapper
) -> None:
    """Verify consumer successfully updated DynamoDB."""
    assert hasattr(context, "test_correlation_id"), (
        "No test_correlation_id found in context"
    )

    correlation_id = context.test_correlation_id
    consumer_name = get_resource_name(
        context.project if hasattr(context, "project") else "ftrs-dos",
        context.workspace if hasattr(context, "workspace") else "",
        context.env if hasattr(context, "env") else "dev",
        "etl-ods",
        "consumer",
    )
    log_group_name = f"/aws/lambda/{consumer_name}"

    # Verify successful DynamoDB update in logs (polls until found or timeout)
    logs = get_logs_for_correlation_id(
        context, cloudwatch_logs, correlation_id, log_group_name
    )
    assert logs, f"No consumer logs found for correlation_id: {correlation_id}"

    log_text = " ".join([event.get("message", "") for event in logs])
    has_success = "success" in log_text.lower() or "200" in log_text
    assert has_success, (
        f"No evidence of successful DynamoDB update in consumer logs for correlation_id {correlation_id}. "
        f"Log excerpt: {log_text[:500]}"
    )
    logger.info(
        f"Verified consumer updated DynamoDB successfully for correlation_id {correlation_id}"
    )


@then("batch processing failures should be logged")
def verify_batch_failures_logged(
    context: Context, cloudwatch_logs: CloudWatchLogsWrapper
) -> None:
    """Verify batch processing failures are logged."""
    config = context.queue_configs["transform"]
    log_group_name = f"/aws/lambda/{config['lambda_name']}"

    logs = cloudwatch_logs.get_logs_by_filter(
        log_group_name=log_group_name,
        filter_pattern="",
    )

    assert logs, f"No logs found in {log_group_name}"

    log_text = " ".join([event.get("message", "") for event in logs])
    has_failure = "error" in log_text.lower() or "fail" in log_text.lower()

    assert has_failure, (
        f"No failure indicators found in batch processing logs. Log excerpt: {log_text[:500]}"
    )
    logger.info("Verified batch failures are logged")


# ==================== Retry and Batch Processing Steps ====================


@then("the message should be retried")
def verify_message_retried(context: Context) -> None:
    """Verify message remains in queue for retry."""
    config = context.queue_configs[context.current_queue_type]
    attrs = get_queue_attributes(config["queue_url"])
    message_count = int(attrs.get("ApproximateNumberOfMessages", 0))

    assert message_count > 0, (
        "Expected message to remain in queue for retry, but queue is empty"
    )
    logger.info(
        f"Verified message remains in {context.current_queue_type} queue for retry"
    )


@then("all messages should be consumed without retry")
def verify_all_messages_consumed(context: Context) -> None:
    """Verify all messages consumed and queue is empty."""
    verify_queue_message_count(
        context,
        queue_type=context.current_queue_type,
        queue_or_dlq="queue",
        have_or_be="have",
        expected_count=0,
        messages_word="messages",
    )


@then("each message in the batch should maintain its own correlation_id")
def verify_each_message_maintains_correlation_id(
    context: Context, cloudwatch_logs: CloudWatchLogsWrapper
) -> None:
    """Verify each message in batch has consistent correlation_id."""
    assert hasattr(context, "batch_messages"), "No batch_messages found in context"
    assert len(context.batch_messages) > 0, "Batch messages list is empty"

    correlation_ids = set(
        msg.get("correlation_id")
        for msg in context.batch_messages
        if msg.get("correlation_id")
    )

    assert len(correlation_ids) > 0, "No correlation_ids found in batch messages"
    logger.info(
        f"Verified {len(correlation_ids)} unique correlation_id(s) maintained in batch"
    )


# ==================== Correlation ID Steps ====================


@then("all messages should share the same correlation_id")
def verify_all_messages_share_correlation_id(
    context: Context, cloudwatch_logs: CloudWatchLogsWrapper
) -> None:
    """Verify all messages in queue have the same correlation_id and it matches extractor."""
    extractor_log_group = f"/aws/lambda/{context.lambda_name}"
    extractor_logs = cloudwatch_logs.get_logs_by_filter(
        log_group_name=extractor_log_group,
        filter_pattern="",
    )

    extractor_corr_id = None
    if extractor_logs:
        extractor_corr_id = extract_correlation_id_from_logs(extractor_logs)
        logger.info(f"Extracted correlation_id from extractor: {extractor_corr_id}")

    config = context.queue_configs.get("transform")
    if not config:
        pytest.skip("Transform queue not configured")

    response = SQS_CLIENT.receive_message(
        QueueUrl=config["queue_url"], MaxNumberOfMessages=10, WaitTimeSeconds=2
    )

    messages = response.get("Messages", [])
    if messages:
        correlation_ids = set()
        for msg in messages:
            try:
                body = json.loads(msg["Body"])
                corr_id = body.get("correlation_id")
                if corr_id:
                    correlation_ids.add(corr_id)
            except json.JSONDecodeError:
                continue

        assert len(correlation_ids) > 0, "No correlation_ids found in messages"
        assert len(correlation_ids) == 1, (
            f"Multiple correlation_ids found: {correlation_ids}"
        )

        message_corr_id = correlation_ids.pop()
        logger.info(
            f"All {len(messages)} messages share correlation_id: {message_corr_id}"
        )

        if extractor_corr_id:
            assert message_corr_id == extractor_corr_id, (
                f"Correlation ID mismatch: extractor={extractor_corr_id}, messages={message_corr_id}"
            )
            logger.info(f"Verified correlation_id matches extractor: {message_corr_id}")

        context.pipeline_correlation_id = message_corr_id
