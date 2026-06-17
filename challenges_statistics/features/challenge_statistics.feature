Feature: Challenge statistics full pipeline
  Kafka events are consumed, stored in PostgreSQL, and queried via gRPC.

  Scenario: Single event flows through Kafka to gRPC stats
    When a CHALLENGE_STATISTICS event is sent to Kafka
      | user_id | challenge_id | user_level               | user_stage             | detected | lesson_id | event_ts                 |
      | user-1  | ch_01        | CHALLENGE_LEVEL_BEGINNER | CHALLENGE_STAGE_WARMUP | true     | lesson-1  | 2026-06-09T16:00:00Z     |
    And the event is processed within 5 seconds
    Then a stats request {"user_id":"user-1","user_level":1,"user_stage":1} returns challenges with
      | challenge_id | times_shown | times_detected | detection_rate |
      | ch_01        | 1           | 1              | 1.0            |

  Scenario: Multiple events aggregate correctly
    When CHALLENGE_STATISTICS events are sent to Kafka
      | user_id | challenge_id | user_level               | user_stage             | detected | lesson_id | event_ts                 |
      | user-1  | ch_01        | CHALLENGE_LEVEL_BEGINNER | CHALLENGE_STAGE_WARMUP | true     | lesson-1  | 2026-06-09T16:00:00Z     |
      | user-1  | ch_01        | CHALLENGE_LEVEL_BEGINNER | CHALLENGE_STAGE_WARMUP | false    | lesson-2  | 2026-06-09T17:00:00Z     |
      | user-1  | ch_02        | CHALLENGE_LEVEL_BEGINNER | CHALLENGE_STAGE_WARMUP | false    | lesson-3  | 2026-06-09T18:00:00Z     |
    And the events are processed within 5 seconds
    Then a stats request {"user_id":"user-1","user_level":1,"user_stage":1} returns challenges with
      | challenge_id | times_shown | times_detected | detection_rate |
      | ch_01        | 2           | 1              | 0.5            |
      | ch_02        | 1           | 0              | 0.0            |

  Scenario: New user with no events returns empty stats
    Then a stats request {"user_id":"new-user","user_level":1,"user_stage":1} returns no challenges

  Scenario: Events at different level/stage are isolated
    When CHALLENGE_STATISTICS events are sent to Kafka
      | user_id | challenge_id | user_level                     | user_stage             | detected | lesson_id | event_ts                 |
      | user-1  | ch_beginner  | CHALLENGE_LEVEL_BEGINNER       | CHALLENGE_STAGE_WARMUP | true     | lesson-1  | 2026-06-09T16:00:00Z     |
      | user-1  | ch_inter     | CHALLENGE_LEVEL_INTERMEDIATE   | CHALLENGE_STAGE_CORE   | true     | lesson-2  | 2026-06-09T17:00:00Z     |
    And the events are processed within 5 seconds
    Then a stats request {"user_id":"user-1","user_level":1,"user_stage":1} returns challenges with
      | challenge_id | times_shown | times_detected | detection_rate |
      | ch_beginner  | 1           | 1              | 1.0            |

  Scenario: Non-challenge events are ignored
    When a raw Kafka message is sent with event_type "LESSON_COMPLETION"
    And 2 seconds have passed
    Then a stats request {"user_id":"user-1","user_level":1,"user_stage":1} returns no challenges

  Scenario: Invalid level in gRPC request returns INVALID_ARGUMENT
    Then a stats request {"user_id":"user-1","user_level":0,"user_stage":1} fails with INVALID_ARGUMENT
