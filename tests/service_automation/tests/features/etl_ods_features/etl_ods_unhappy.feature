@etl-ods @ftrs-pipeline
Feature: ETL Event Flow - Error Handling

  Background:
    Given the ETL ODS infrastructure is available
    And SQS queues are configured with retry policies

  # ==================== Extractor Validation Errors ====================
  Scenario Outline: Verify error handling when invalid date parameter is sent to ETL processor lambda
    Given I trigger the ODS ETL pipeline with invalid date "<invalid_date>"
    Then the lambda should return status code 400
    And the error message should be "Date must be in YYYY-MM-DD format"

    Examples:
      | invalid_date |
      | 2025-13-01   |
      | 01-01-2025   |
      | invalid-date |
      | ""           |

  Scenario: ETL processor lambda invoked without required date parameter
    Given I trigger the ODS ETL pipeline without required parameters
    Then the lambda should return status code 400
    And the error message should be "Date parameter is required"

  Scenario: ETL processor lambda invoked with a long past date
    Given I trigger the ODS ETL pipeline with a long past date "2000-01-01"
    Then the lambda should return status code 400
    And the error message should be "Date must not be more than 185 days in the past"

  # ==================== Permanent Failures - Consumed Immediately ====================
  Scenario: Transform message with 404 error is consumed without retry
    Given I have a transform message that will fail with 404
    When the "transform" lambda processes the message
    Then the logs for the message should contain "Organisation not found in database for ods code"
    And the logs for the message should contain "Permanent failure (status 404)"
    And the logs for the message should contain "Message will be consumed"
    And the "transform" queue should have 0 messages
    And the "transform" DLQ should have 0 messages

  Scenario: Transform message with 400 error goes to DLQ
    Given I have a transform message that will fail with 400
    When the "transform" lambda processes the message
    Then the logs for the message should contain "Unrecoverable failure (TRANSFORMATION_FAILURE): Transformation failed: ValueError: No ODS code identifier found in organization resource. Sending to DLQ immediately"
    And the logs for the message should contain "Processing failed for message id"
    And the message should be moved to "transform" DLQ immediately
    And the "transform" queue should have 0 messages
    And the "transform" DLQ should contain 1 message

  Scenario: Consumer message with 404 error is consumed without retry
    Given I have a consumer message that will fail with 404
    When the "load" lambda processes the message
    Then the logs for the message should contain "Permanent failure (status 404)"
    And the logs for the message should contain "Message will be consumed"
    And the logs for the message should contain "Processing failed for message id"
    And the "load" queue should have 0 messages
    And the "load" DLQ should have 0 messages

  Scenario: Consumer message with 422 error goes to DLQ
    Given I have a consumer message that will fail with 422
    When the "load" lambda processes the message
    Then the logs for the message should contain "Unrecoverable failure (HTTP_422)"
    And the logs for the message should contain "Sending to DLQ immediately"
    And the logs for the message should contain "Processing failed for message id"
    And the message should be moved to "load" DLQ immediately
    And the "load" queue should have 0 messages
    And the "load" DLQ should contain 1 message

  # ==================== Poison Messages - Straight to DLQ ====================
  Scenario: Transform message with malformed JSON goes straight to DLQ
    Given I have a transform message with malformed JSON
    When the "transform" lambda processes the message
    Then the logs for the message should contain "Unrecoverable failure (MalformedJSON)"
    And the logs for the message should contain "Sending to DLQ immediately"
    And the logs for the message should contain "Processing failed for message id"
    And the message should be moved to "transform" DLQ immediately
    And the "transform" queue should have 0 messages
    And the "transform" DLQ should contain 1 message

  Scenario: Transform message with missing required fields goes straight to DLQ
    Given I have a transform message with missing required fields
    When the "transform" lambda processes the message
    Then the logs for the message should contain "Unrecoverable failure (MissingRequiredFields)"
    And the logs for the message should contain "Sending to DLQ immediately"
    And the logs for the message should contain "missing required fields"
    And the message should be moved to "transform" DLQ immediately
    And the "transform" queue should have 0 messages
    And the "transform" DLQ should contain 1 message

  Scenario: Transform message with invalid FHIR structure goes straight to DLQ
    Given I have a transform message with invalid FHIR structure
    When the "transform" lambda processes the message
    Then the logs for the message should contain "Unrecoverable failure"
    And the logs for the message should contain "Sending to DLQ immediately"
    And the message should be moved to "transform" DLQ immediately
    And the "transform" queue should have 0 messages
    And the "transform" DLQ should contain 1 message

  Scenario: Consumer message with malformed JSON goes straight to DLQ
    Given I have a consumer message with malformed JSON
    When the "load" lambda processes the message
    Then the logs for the message should contain "Unrecoverable failure (MalformedJSON)"
    And the logs for the message should contain "Sending to DLQ immediately"
    And the logs for the message should contain "Processing failed for message id"
    And the message should be moved to "load" DLQ immediately
    And the "load" queue should have 0 messages
    And the "load" DLQ should contain 1 message

  Scenario: Consumer message with missing required fields goes straight to DLQ
    Given I have a consumer message with missing required fields
    When the "load" lambda processes the message
    Then the logs for the message should contain "Message id"
    And the logs for the message should contain "missing required fields"
    And the logs for the message should contain "Unrecoverable failure (MissingRequiredFields)"
    And the logs for the message should contain "Sending to DLQ immediately"
    And the message should be moved to "load" DLQ immediately
    And the "load" queue should have 0 messages
    And the "load" DLQ should contain 1 message

  Scenario: Consumer message with invalid structure goes straight to DLQ
    Given I have a consumer message with invalid structure
    When the "load" lambda processes the message
    Then the logs for the message should contain "Unrecoverable failure"
    And the logs for the message should contain "Sending to DLQ immediately"
    And the message should be moved to "load" DLQ immediately
    And the "load" queue should have 0 messages
    And the "load" DLQ should contain 1 message

  # ==================== Data Validation and Processing Errors ====================
  Scenario: Transformer handles invalid ODS code format
    Given I have a transform message with invalid ODS code format
    When the "transform" lambda processes the message
    Then the logs for the message should contain "ODS code validation failed"
    And the logs for the message should contain "Error processing organisation with ods_code"

  Scenario: Transformer handles organisation with no identifier
    Given I have a transform message with organisation missing identifier
    When the "transform" lambda processes the message
    Then the logs for the message should contain "Organisation has no identifier"
    And the logs for the message should contain "Permanent failure (status 422)"
    And the logs for the message should contain "Message will be consumed"


  Scenario: Transformer handles timeout fetching UUID from internal API
    Given I have a transform message for valid organisation
    When the "transform" lambda processes the message
    Then the message should be retried
    And the logs for the message should contain "Request failed for message id"
    And the logs for the message should contain "Retryable HTTP error"
    And the logs for the message should contain "Processing failed - message will be retried"

  # ==================== Batch Processing Failures ====================
  Scenario: Transformer handles partial batch failure
    Given I have multiple transform messages in a batch
    And some messages in the batch will fail permanently
    When the transformer processes the batch
    Then successful messages should be sent to load queue
    And batch processing failures should be logged
    And the logs for the message should contain "Processing"
    And the logs for the message should contain "records in transformer"
    And the logs for the message should contain "Message will be consumed"
    And the logs for the message should contain "Successfully transformed organisation"
    And each message in the batch should maintain its own correlation_id

  Scenario: Transformer handles batch where all messages fail permanently
    Given I have multiple transform messages that will all fail with 404
    When the transformer processes the batch
    Then all messages should be consumed without retry
    And no messages should be sent to load queue
    And the logs for the message should contain "Permanent failure (status 404)"
    And the logs for the message should contain "Message will be consumed"
