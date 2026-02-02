@etl-ods
Feature: ETL Event Flow - Happy Path
Feature: Ensure messages from Lambda are processed and stored correctly in DynamoDB

  Background:
    Given extract ODS organisation records modified since yesterday
    And extract detailed organisation information for those ODS codes

  Scenario: Complete ETL flow from extractor through transformer to consumer
    Given I have a organisation repo
    And I create a model in the repo from json file "Organisation/organisation-with-4-endpoints.json" using specific ODS codes
    When I trigger the ODS ETL pipeline with the valid date
    Then the "transform" queue should have 1 messages
    And the transformer should fetch UUIDs and send to load queue
    And the consumer should update DynamoDB successfully
    And all messages should share the same correlation_id
    And the organisation data should be updated in DynamoDB for "single" ODS codes

  Scenario: Organisation data is successfully written to DynamoDB for all odscode
    Given I have a organisation repo
    And I create 10 models in the repo from json file "Organisation/organisation-with-4-endpoints.json" using context ODS codes
    When I trigger the ODS ETL pipeline with the valid date
    Then the organisation data should be updated in DynamoDB for "all" ODS codes
    And all messages should share the same correlation_id

  Scenario: ETL extractor runs on scheduled trigger from EventBridge
    Given I have a organisation repo
    When I trigger the ODS ETL pipeline with scheduled execution flag
    Then the lambda should return status code 200
    And organisations should be extracted for the calculated date
    And all messages should share the same correlation_id

  Scenario: ETL extractor handles manual invocation differently from scheduled
    Given I have a organisation repo
    When I trigger the ODS ETL pipeline with the valid date
    Then the lambda should return status code 200

