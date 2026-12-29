# AI Workflow Automation Engine

A local portfolio MVP for event-driven automation. Define a dependency graph in JSON, submit a run through REST or an authenticated webhook, process the persistent SQLite queue, pause for human approval, and inspect execution logs. Includes cycle validation, allowlisted tools, retry tracking, rejection and explicit offline LLM simulation.

## Quick start

Python 3.11+: `pip install -r requirements.txt`, then `uvicorn app:app --host 127.0.0.1 --port 8001`. Open http://localhost:8001. Register the sample workflow, queue a run, process it, approve, then process again. API docs at /docs. Set WORKFLOW_KEY to a unique secret and WORKFLOW_DB for persistent storage. Default local demo key: demo-local-key.

Tests: `python -m unittest discover -s tests -v`.

## Design

Webhook/API → persisted workflow and queue → deterministic topological executor → safe tool / simulated LLM / human approval → audit log and outputs.

The worker uses an explicit tick endpoint, not a continuous distributed worker. Three immediate attempts are logged for failing nodes; production should use backoff and idempotency. LLM mode is an honest offline template simulation (zero provider tokens/cost), not a real model. Next: provider adapter, MCP tool registry, async worker service, distributed queue, quotas, model usage reporting, authentication and role-based approval, branching and observability. No external calls or private company data.

## 中文

工作流程自動化原型：提供 REST/Webhook、DAG 驗證、SQLite 持久化佇列、白名單工具、人工審核、失敗重試與稽核紀錄。LLM 節點為離線模擬，尚未整合真實模型與 MCP。
