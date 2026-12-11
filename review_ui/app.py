"""The review screen: a page that lists risky claims and sends the reviewer's decision.

    uvicorn review_ui.app:app --host 0.0.0.0 --port 8501

It reads the lake (never the truth bucket) and writes only to review.feedback.
"""

from __future__ import annotations

import html
import os
from typing import Any

from fastapi import FastAPI, Form
from fastapi.responses import HTMLResponse, RedirectResponse

from contracts import categories
from review_ui import queue

app = FastAPI(title="Denial Shield review screen")
REVIEWER = os.environ.get("REVIEWER_ID", "REV-1")

_STYLE = """
body{font-family:system-ui,sans-serif;margin:24px;color:#1f2328}
table{border-collapse:collapse;width:100%}td,th{border-bottom:1px solid #d0d7de;
padding:8px;vertical-align:top;text-align:left}th{background:#f6f8fa}
.high{color:#b42318;font-weight:600}.issue{margin:0 0 6px}.muted{color:#59636e}
form{display:inline}button{margin:2px;padding:4px 10px}select,input{margin:2px}
"""


def _issues(issues: Any) -> str:
    if issues is None or not len(issues):
        return '<span class="muted">no explanation</span>'
    parts = []
    for issue in issues:
        evidence = "; ".join(html.escape(str(e)) for e in (issue.get("evidence") or []))
        parts.append(
            f'<p class="issue"><b>{html.escape(str(issue.get("category")))}</b>: '
            f"{html.escape(str(issue.get('reason')))}<br>"
            f'<span class="muted">evidence: {evidence}</span><br>'
            f"fix: {html.escape(str(issue.get('suggested_fix')))}</p>"
        )
    return "".join(parts)


def _actions(row: Any) -> str:
    hidden = (
        f'<input type="hidden" name="prediction_id" value="{html.escape(row.prediction_id)}">'
        f'<input type="hidden" name="claim_id" value="{html.escape(row.claim_id)}">'
    )
    options = "".join(f"<option>{name}</option>" for name in categories())
    return (
        f'<form method="post" action="/feedback">{hidden}'
        '<button name="decision" value="accepted">Accept</button>'
        '<button name="decision" value="rejected">Reject</button></form><br>'
        f'<form method="post" action="/feedback">{hidden}'
        f'<select name="category">{options}</select>'
        '<input name="reason" placeholder="corrected reason">'
        '<button name="decision" value="edited">Edit</button></form>'
    )


@app.get("/", response_class=HTMLResponse)
def page() -> str:
    """Show the claims waiting for a decision."""
    try:
        rows = queue.load_queue(int(os.environ.get("REVIEW_LIMIT", "50")))
        error = ""
    except Exception as problem:  # the tables may not exist yet
        rows, error = None, f"<p>Cannot read the lake yet: {html.escape(str(problem))}</p>"
    body = []
    if rows is not None:
        for row in rows.itertuples():
            level = "high" if row.risk_level == "high" else ""
            body.append(
                f"<tr><td>{html.escape(row.claim_id)}<br><span class='muted'>"
                f"{html.escape(str(row.event_time))}</span></td>"
                f"<td>{html.escape(str(row.payer_id))}</td>"
                f"<td class='{level}'>{row.risk_score:.2f} ({html.escape(row.risk_level)})</td>"
                f"<td>{_issues(row.issues)}</td><td>{_actions(row)}</td></tr>"
            )
    table = (
        "<table><tr><th>Claim</th><th>Payer</th><th>Risk</th><th>Explanation</th>"
        f"<th>Decision</th></tr>{''.join(body)}</table>"
        if body
        else "<p>Nothing to review.</p>"
    )
    return (
        f"<!DOCTYPE html><html><head><title>Review queue</title><style>{_STYLE}</style>"
        f"</head><body><h1>Review queue</h1><p class='muted'>Reviewer {html.escape(REVIEWER)}"
        f". High-risk or abstained predictions without a decision.</p>{error}{table}"
        "</body></html>"
    )


@app.post("/feedback")
def feedback(
    prediction_id: str = Form(...),
    claim_id: str = Form(...),
    decision: str = Form(...),
    category: str | None = Form(None),
    reason: str | None = Form(None),
) -> RedirectResponse:
    """Send the decision to review.feedback, then show the queue again."""
    edited = decision == "edited"
    message = queue.feedback_message(
        prediction_id,
        claim_id,
        REVIEWER,
        decision,
        queue.sim_now(),
        category=category if edited else None,
        reason=(reason or None) if edited else None,
    )
    queue.send([message])
    return RedirectResponse("/", status_code=303)


@app.get("/health")
def health() -> dict[str, str]:
    """Say that the screen is running."""
    return {"status": "ok"}
