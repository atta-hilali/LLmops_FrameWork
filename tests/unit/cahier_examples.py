"""The example messages of cahier sections 3.3 to 3.6, copied without changes."""

CLAIM = {
    "schema_version": "1.0",
    "claim_id": "C-000123",
    "event_time": "2026-03-02T10:15:00Z",
    "provider_id": "PRV-07",
    "payer_id": "PAYER-B",
    "patient": {"patient_id": "PT-5521", "age": 54, "plan_type": "PPO"},
    "date_of_service": "2026-02-27",
    "diagnosis_codes": ["M54.5"],
    "service_lines": [
        {"line_id": "L1", "procedure_code": "99213", "units": 1, "charge": 120.0},
        {"line_id": "L2", "procedure_code": "72148", "units": 1, "charge": 900.0},
    ],
    "prior_auth": {
        "ref": "AUTH-5531",
        "valid_from": "2026-02-01",
        "valid_until": "2026-02-25",
    },
    "attachments": ["clinical_note"],
    "clinical_note": "Patient reports low back pain for 6 weeks ...",
}

RESPONSE = {
    "schema_version": "1.0",
    "response_id": "R-000981",
    "claim_id": "C-000123",
    "event_time": "2026-03-09T08:00:00Z",
    "claim_status": "PARTIAL",
    "lines": [
        {"line_id": "L1", "status": "PAID", "paid": 120.0},
        {
            "line_id": "L2",
            "status": "DENIED",
            "paid": 0.0,
            "group_code": "CO",
            "carc": "197",
            "rarc": "N54",
            "message": "Precertification/authorization absent.",
        },
    ],
}

PREDICTION = {
    "schema_version": "1.0",
    "prediction_id": "P-000555",
    "claim_id": "C-000123",
    "event_time": "2026-03-02T10:15:02Z",
    "risk_score": 0.87,
    "risk_level": "high",
    "issues": [
        {
            "line_ids": ["L2"],
            "category": "prior_authorization",
            "reason": "Authorization expired before the date of service",
            "evidence": [
                "prior_auth.valid_until = 2026-02-25",
                "date_of_service = 2026-02-27",
            ],
            "suggested_fix": "Renew or extend the authorization before submitting",
        }
    ],
    "evidence_status": "sufficient",
    "abstained": False,
    "explained_by": "llm",
    "versions": {
        "risk_model": "risk-xgb:7",
        "llm": "shield-lora:3",
        "prompt": "p-2.1",
        "features": "f-1.4",
    },
    "latency_ms": {"risk": 40, "llm": 2100},
}

FEEDBACK = {
    "schema_version": "1.0",
    "feedback_id": "F-000044",
    "prediction_id": "P-000555",
    "claim_id": "C-000123",
    "event_time": "2026-03-02T10:20:00Z",
    "reviewer_id": "REV-1",
    "decision": "edited",
    "corrected_category": "prior_authorization",
    "corrected_reason": "Authorization expired 2 days before service",
    "comment": "Fix is right, reason wording improved",
}
