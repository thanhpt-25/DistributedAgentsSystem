# Kế hoạch: DAS Console v2, UI admin để quản lý agents và communication

Trạng thái: **bản nháp để Neo duyệt** (2026-12-09). Đây là tài liệu kế hoạch, chưa có code UI. Mọi nhận định về hiện
trạng đều dẫn file trong repo; chỗ nào là phỏng đoán thì ghi rõ "(giả định)".

## 1. Tóm tắt

DAS **đã có** một console admin (`console/`, React 19 + CoreUI, 6 trang) theo dõi Requests, Agents, DLQ và Usage. Nó
trả lời tốt câu hỏi "hệ thống có đang chạy không", nhưng gần như không trả lời được câu hỏi "các agent đã **làm việc với
nhau** thế nào để ra câu trả lời này": plan DAG, ai nhận Job nào, Job nào đọc kết quả của Job nào (handoff), reviewer
trả lại bao nhiêu lần và vì sao, lúc nào replan, LLM call nào chậm hoặc tốn tiền.

Đề xuất: **không viết lại**, mà nâng console hiện có thành v2 theo 5 phase:

| Phase | Trọng tâm | Cần backend mới? |
|---|---|---|
| A | Communication view của một Request (DAG + swimlane + message inspector), chỉ từ API đã có | Không |
| B | Agent detail, capability catalog, fleet live feed | Có (3 endpoint + 1 event stream toàn cục) |
| C | Trace và debug: verdict của reviewer, handoff, liên kết Jaeger/log | Có (lưu verdict, trace_id, Loki) |
| D | Audit log, cấu hình hiệu lực (read-only), quản lý tenant và key | Có, thay đổi lớn nhất |
| E | Chất lượng: kết quả eval, xu hướng; hoàn thiện UX, a11y, hiệu năng | Có (ít) |

Phase A làm được ngay và cho giá trị lớn nhất với chi phí thấp nhất, vì `GET /v1/requests/{id}?detail=true` đã trả về
đủ `depends_on`, `worker_id`, `attempt`, `result` và `transitions` có thời điểm.

## 2. Bối cảnh và hiện trạng

### 2.1 Console hiện có

Nguồn: `console/README.md`, `console/src/`.

- Stack: React 19, TypeScript strict, Vite 8, CoreUI for React 5 (sidebar, bảng, modal, light/dark), TanStack Query 5
  (cache, poll 5 s), react-router 7 (`HashRouter`), Chart.js. Test: Vitest + jsdom cho mọi trang, Playwright cho 10
  luồng e2e với `e2e/mock-gateway.mjs`, ngưỡng coverage 85/80/70.
- Không có server riêng: nginx (`deploy/config/console.nginx.conf`) phục vụ bản build và proxy `/v1`, `/healthz` sang
  Gateway (same-origin, CSP chặt, SSE với `proxy_buffering off`). Image chạy non-root.
- Đăng nhập bằng API key, lưu `sessionStorage`; console probe quyền rồi chỉ hiện trang được phép (Operator / tenant
  admin / read-only). `tests/unit/test_console_static.py` bắt mọi path console gọi phải có trong `ROUTE_SCOPES`.
- Các trang: Overview, Requests (lọc, submit), Request detail (Jobs, transitions, token, cost, budget, webhook, final
  result, cancel, live event tail qua SSE), Agents (registry, drain/undrain), Dead letters (replay/discard), Usage & cost.
- README console tự ghi những thứ **chưa** có vì thiếu endpoint: audit, nội bộ Redis/RabbitMQ, sửa cấu hình.

### 2.2 API Gateway hiện có

Toàn bộ route nằm trong `das/tenancy/scopes.py` (`ROUTE_SCOPES`):

| Route | Quyền |
|---|---|
| `POST /v1/requests`, `POST /v1/requests/{id}/cancel` | submit |
| `GET /v1/requests`, `GET /v1/requests/{id}` (`?detail=true`), `GET /v1/requests/{id}/events` (SSE), `GET /v1/agents`, `GET /v1/usage`, `GET /v1/openapi.json` | read |
| `GET /v1/admin/dlq`, `GET /v1/admin/dlq/{id}`, `POST .../replay`, `POST .../discard` | admin (trong tenant) |
| `POST /v1/admin/agents/{id}/drain`, `/undrain`, `GET /v1/admin/usage` | operator |
| `GET /healthz` | public |

Event SSE của một Request (`docs/api.md`, "Event streams"): `request.created`, `request.planned` (Job ids,
capabilities, dependencies), `job.transition`, `request.reopened`, `request.replanned`, và các event kết thúc. Event
**không** chứa prompt, instruction hay kết quả. Chỉ có stream theo từng Request, không có stream toàn hệ thống.

### 2.3 "Agent" trong DAS là gì

- Agent là **process** tự đăng ký vào Agent_Registry trong Redis (`das/registry/registry.py`, `das/models/agent.py`):
  `agent_id`, `role` (manager/worker), `host`, `capabilities`, `concurrency_limit`, `status`
  (Available/Unavailable/Draining), `last_heartbeat`, `in_flight`, `capability_descriptions` (capability card, Phase 8).
- Agent **không được tạo qua API**: nó sinh ra khi chạy `das run --config <yaml>` (Compose, Helm). Vì vậy "quản lý
  agent" trong UI nghĩa là: xem đội hình, sức khỏe, tải, capability; drain/undrain; xem cấu hình hiệu lực; chứ không
  phải CRUD như một bảng dữ liệu. Scale và cấu hình vẫn đi qua Compose/Helm (xem câu hỏi mở Q1).

### 2.4 "Communication" giữa các agent

Không có chat trực tiếp giữa agent. Giao tiếp là các thông điệp sau, đều có thể hiển thị:

| Thông điệp | Từ → đến | Ở đâu trong code | UI thấy được hôm nay? |
|---|---|---|---|
| Plan (DAG các Job) | Manager (Planner) | `das/manager/planner.py`, event `request.planned` | Danh sách Job, không có đồ thị |
| Job dispatch kèm brief (goal, plan outline, role, now, done_when) | Manager → Worker qua transport theo capability | `das/manager/brief.py`, `das/models/results.py` | Chỉ instruction (`?detail=true`) |
| Handoff: kết quả phụ thuộc, đầy đủ hoặc tóm tắt + tool `read_result` | Worker A → Worker B (qua Manager) | `das/worker/handoff.py` | Không |
| Job_Result (content, summary, usage, duration) | Worker → Manager (inbox stream) | `das/models/results.py`, `das/manager/ingest.py` | Có (`?detail=true`) |
| Review verdict pass/rework/fail + feedback | Reviewer (Manager) → Worker (rework) | `das/manager/reviewer.py`, `review_feedback` trong `das/models/job.py` | Không; chỉ có metric `das_review_verdicts_total` |
| Replan | Manager | `das/manager/replan.py`, event `request.replanned` | Chỉ là một dòng transition |
| Lệnh điều khiển (cancel) | Gateway → Manager qua gRPC | `das/transport/grpc_rpc.py` | Chỉ thấy kết quả |
| Tổng hợp cuối | Summarizer | `das/manager/summarizer.py` | `final_result.summary` |

### 2.5 Quan sát hệ thống

- Prometheus có sẵn nhiều metric hữu ích cho UI: `das_queue_depth`, `das_worker_jobs_in_flight`,
  `das_worker_concurrency_limit`, `das_job_execution_seconds`, `das_llm_call_duration_seconds`, `das_llm_tokens_total`,
  `das_llm_estimated_cost_total`, `das_review_verdicts_total`, `das_job_truncated_total`, `das_llm_fallbacks_total`,
  `das_capability_workers`... (`das/observability/metrics.py`).
- Tracing OpenTelemetry sang Jaeger; Gateway đọc `traceparent` (`das/gateway/app.py`) nhưng API **không trả** `trace_id`,
  nên console không deep-link được sang trace.
- Log là JSON ra stdout; audit của admin API là **dòng log** (`das/gateway/audit.py`), không truy vấn được qua API.
- Cấu hình, tenant, API key nằm trong YAML/env (`docs/configuration.md`, `docs/tenancy.md`), không có API đọc/ghi.

## 3. Mục tiêu, phạm vi, ngoài phạm vi

**Mục tiêu**

1. Trong 30 giây, operator biết hệ thống có khỏe không và nghẽn ở đâu (capability nào thiếu worker, queue nào dâng).
2. Với một Request bất kỳ, developer nhìn thấy toàn bộ cuộc "hội thoại" giữa các agent: ai làm gì, theo thứ tự nào,
   đọc gì của ai, bị review trả lại ra sao, tốn bao nhiêu token và thời gian ở mỗi bước.
3. Mọi thao tác thay đổi trạng thái (drain, replay, discard, cancel, sau này là sửa cấu hình/key) đều có xác nhận, được
   phân quyền và để lại audit truy vấn được.
4. Tenant admin tự phục vụ trong phạm vi tenant của mình mà không thấy dữ liệu tenant khác.

**Trong phạm vi**: nâng cấp `console/`, các endpoint Gateway cần thiết, event stream toàn cục, lưu verdict và audit,
tích hợp Jaeger/Prometheus/Loki ở mức deep-link hoặc proxy chỉ đọc.

**Ngoài phạm vi (v2)**: thay Grafana (vẫn dùng cho lịch sử metric dài hạn); IDE chỉnh prompt/plan; autoscaling từ UI;
console multi-cluster; app mobile.

### Personas

| Persona | Khóa | Cần gì |
|---|---|---|
| Platform operator | Operator key | Đội hình agent, queue, drain, DLQ mọi tenant, cấu hình, key |
| Tenant admin | Key có scope `admin` | Request, DLQ, usage, audit của tenant mình |
| Developer / prompt engineer | Key `read` (+ `submit`) | Debug một Request: DAG, handoff, review, LLM call, so sánh lần chạy |
| Viewer / quản lý | Key `read` | Dashboard, chi phí, chất lượng |

## 4. User stories và tiêu chí chấp nhận

Mã story: `AG` agents, `CM` communication, `TR` trace/debug, `LG` logs, `CF` cấu hình, `AC` quyền/audit, `QL` chất
lượng. Cột P là phase dự kiến.

### 4.1 Quản lý agents (AG)

| Mã | Story | Tiêu chí chấp nhận | P |
|---|---|---|---|
| AG-1 | Là operator, tôi xem đội hình agent theo role, host, trạng thái, tải | Bảng có lọc theo role/status/capability; cột `in_flight / concurrency_limit` dạng thanh; heartbeat quá hạn tô đỏ; tự cập nhật ≤ 5 s | B |
| AG-2 | Là operator, tôi mở trang chi tiết một agent | Hiện capability + capability card, heartbeat gần nhất, 50 Job gần nhất (request, job, kết quả, thời lượng), tỉ lệ lỗi và p95 thời gian Job 1 h/24 h | B |
| AG-3 | Là operator, tôi drain/undrain với xác nhận | Có hộp xác nhận ghi rõ số Job đang chạy; trạng thái chuyển Draining → drained khi `in_flight = 0`; có audit | A (đã có, chỉ chỉnh UX) |
| AG-4 | Là operator, tôi xem capability catalog | Mỗi capability: mô tả (card), số worker Available, queue depth, Job/phút, p95, cảnh báo khi 0 worker | B |
| AG-5 | Là operator, tôi xem cấu hình hiệu lực của một agent | YAML đã redact secret, hash cấu hình, phiên bản DAS; đánh dấu agent lệch cấu hình so với cùng role | D |
| AG-6 | Là tenant admin, tôi chỉ thấy agent theo cách Phase 5 cho phép | Không lộ `agent_id`/host với tenant không phải default (giữ đúng Req 2.6 Phase 5) | B |

### 4.2 Communication giữa agents (CM)

| Mã | Story | Tiêu chí chấp nhận | P |
|---|---|---|---|
| CM-1 | Là developer, tôi thấy plan của Request dạng đồ thị | DAG từ `depends_on`; node tô màu theo trạng thái Job; nhãn capability, worker, attempt; Job replan hiển thị thành nhánh mới, Job cũ mờ đi | A |
| CM-2 | Là developer, tôi thấy timeline dạng swimlane | Một làn cho Manager, mỗi worker một làn; thanh Dispatched → Succeeded/Failed theo `transitions[].at`; retry và rework là thanh riêng; zoom/pan | A |
| CM-3 | Là developer, tôi bấm vào một mũi tên/thanh để xem thông điệp | Panel bên phải: instruction, brief (khi có API), kết quả (content + summary), usage, thời lượng, lỗi; nội dung dài cuộn ảo, có nút copy; không render HTML | A (một phần), C (brief, handoff) |
| CM-4 | Là developer, tôi xem Request đang chạy cập nhật trực tiếp | Đồ thị và swimlane cập nhật theo SSE `job.transition`, không reload; reconnect với `Last-Event-ID` (đã có trong `src/api/events.ts`) | A |
| CM-5 | Là operator, tôi xem live feed toàn hệ thống | Luồng event mọi Request (lọc theo tenant, capability, loại event, trạng thái); tạm dừng/tiếp tục; giữ tối đa N dòng | B |
| CM-6 | Là developer, tôi thấy review trả lại Job và vì sao | Verdict pass/rework/fail, feedback, lần rework; badge trên node DAG | C |
| CM-7 | Là developer, tôi thấy handoff | Mũi tên giữa Job ghi "đầy đủ" hay "tóm tắt (x KB bị cắt)" và số lần Worker gọi `read_result` | C |
| CM-8 | Là developer, tôi so sánh hai lần chạy cùng prompt | Diff số Job, token, thời gian, verdict, final summary (side-by-side) | E |

### 4.3 Trace và debug (TR)

| Mã | Story | Tiêu chí chấp nhận | P |
|---|---|---|---|
| TR-1 | Mở trace Jaeger của Request | Nút "Open trace" khi API trả `trace_id`; URL Jaeger cấu hình được | C |
| TR-2 | Xem từng LLM call của một Job | Provider, model, fallback hay không, token, cost, thời lượng, số retry, số tool call | C |
| TR-3 | Thấy vì sao Request thất bại trong một màn | Ô "root cause": lỗi Job đầu tiên, budget, DLQ liên quan, verdict fail; liên kết tới DLQ record | A |
| TR-4 | Tìm Request | Tìm theo request_id, trạng thái, tenant, capability, worker, khoảng thời gian, có lỗi gì | B |

### 4.4 Logs (LG)

| Mã | Story | Tiêu chí chấp nhận | P |
|---|---|---|---|
| LG-1 | Xem log liên quan một Request | Tab Logs trong Request detail, lọc theo level/role; dữ liệu từ Loki (đề xuất) theo `request_id`; secret đã redact sẵn ở nguồn | C |
| LG-2 | Xem log một agent | Tab Logs trong Agent detail, tail trực tiếp | C |

### 4.5 Cấu hình (CF)

| Mã | Story | Tiêu chí chấp nhận | P |
|---|---|---|---|
| CF-1 | Xem cấu hình hiệu lực mỗi role | Read-only, secret luôn là `***`, hiện nguồn của từng giá trị (env/file/default) | D |
| CF-2 | Xem Price_Table, giới hạn client, review policy, model theo capability | Read-only, liên kết tới tài liệu | D |
| CF-3 | Sửa tenant settings (quota, max_priority, default_budget) | Chỉ khi chọn Q2 = "lưu trong Redis"; có diff trước khi lưu, audit, rollback | D |

### 4.6 Quyền và audit (AC)

| Mã | Story | Tiêu chí chấp nhận | P |
|---|---|---|---|
| AC-1 | Console chỉ hiện điều key được làm | Giữ cơ chế probe hiện có; nút bị ẩn chứ không disable khi thiếu quyền; 403 hiện thông báo rõ | A |
| AC-2 | Xem audit log | Bảng audit (ai: fingerprint/tenant, làm gì, target, kết quả, lúc nào); lọc; tenant admin chỉ thấy tenant mình | D |
| AC-3 | Quản lý tenant và key | Tạo/thu hồi/xoay key, gán scope; giá trị key chỉ hiện một lần lúc tạo | D (phụ thuộc Q2) |
| AC-4 | Đăng nhập SSO | OIDC qua oauth2-proxy trước nginx, map group → Operator/tenant; vẫn hỗ trợ API key | D |

### 4.7 Chất lượng (QL)

| Mã | Story | Tiêu chí chấp nhận | P |
|---|---|---|---|
| QL-1 | Xem kết quả `das eval-answers` | Bảng các run: điểm DAS vs Single, token, thời gian; drill-down theo task | E |
| QL-2 | Xem xu hướng chất lượng vận hành | Tỉ lệ rework/fail của reviewer, truncation, fallback theo ngày (từ Prometheus) | E |

## 5. Kiến trúc và tech stack đề xuất

### 5.1 Nguyên tắc

- **Tiếp tục console hiện có.** Stack đang tốt, có test và CI; viết lại là rủi ro không cần thiết. Mọi trang mới theo
  đúng quy ước trong `console/README.md` (TanStack Query giữ server state, filter trong URL, không
  `dangerouslySetInnerHTML`).
- **Gateway vẫn là nguồn duy nhất.** Console không nói chuyện trực tiếp với Redis/RabbitMQ. Thứ gì UI cần thì thêm
  endpoint có trong `ROUTE_SCOPES`, để `test_console_static.py` và authz tiếp tục bảo vệ.
- **Phân trang và giới hạn mọi thứ.** Request lớn có thể có hàng chục Job và kết quả hàng chục KB.

### 5.2 Bổ sung vào frontend

| Nhu cầu | Đề xuất | Lý do / trade-off |
|---|---|---|
| DAG và đồ thị agent | `@xyflow/react` (React Flow) + `elkjs` cho layout | Có zoom/pan, node tuỳ biến bằng React, a11y khá; ELK cho DAG phân lớp đẹp hơn dagre nhưng bundle nặng hơn, nên lazy-load |
| Swimlane timeline | Tự vẽ bằng SVG + `d3-scale` | Thư viện Gantt sẵn có khó tuỳ biến; dữ liệu nhỏ (≤ vài trăm thanh) |
| Danh sách dài (live feed, log) | `@tanstack/react-virtual` | Cùng hệ TanStack, nhẹ |
| Realtime | Giữ SSE-over-fetch hiện có (`src/api/events.ts`), thêm stream toàn cục | Không cần WebSocket: luồng một chiều, đi qua nginx đã cấu hình |
| Biểu đồ vận hành | Giữ Chart.js; số liệu từ endpoint Gateway proxy Prometheus | Không mở Prometheus trực tiếp ra trình duyệt |
| Code splitting | `React.lazy` theo route | Trang graph không làm chậm Overview |

### 5.3 Bổ sung vào backend

- **Event stream toàn cục**: thêm Redis stream `das:events:global` (và twin theo tenant) được ghi **trong cùng các Lua
  script** đang ghi stream event của từng Request, theo đúng mẫu "twin keys" của Phase 5. Có `MAXLEN` riêng. SSE
  `GET /v1/admin/events` đọc từ đó.
- **Lưu verdict của reviewer** vào trạng thái Job (verdict, feedback, lần) và phát event mới `job.reviewed`. Đây là
  thay đổi state/event: cần requirement mới trong spec và giữ wire-format baseline (field optional, bỏ khi rỗng như
  `review_feedback`).
- **Chỉ số theo agent**: index `das:agent:{id}:jobs` (sorted set, có TTL/retention) ghi khi Job được claim; thống kê
  tỉ lệ lỗi/p95 lấy từ Prometheus.
- **Proxy Prometheus chỉ đọc**: `GET /v1/admin/metrics` với danh sách truy vấn **đặt tên trước** (không nhận PromQL tự
  do từ trình duyệt), operator-only.
- **Logs**: thêm Loki + Promtail vào observability stack (`deploy/`), console deep-link hoặc gọi qua endpoint proxy có
  lọc `request_id`/tenant. Không tự xây kho log trong Redis.
- **Audit**: ngoài dòng log, `AuditMiddleware` ghi thêm vào Redis stream `das:audit` (+ twin theo tenant) có retention.

### 5.4 Sơ đồ

```text
Trình duyệt (Console v2: React, CoreUI, React Flow)
     │  same-origin
     ▼
nginx (console image) ──/v1, /healthz──► Gateway (FastAPI)
                                          ├─ Redis: requests, jobs, events/{id}, events:global*, audit*, agent index*
                                          ├─ Prometheus (proxy truy vấn đặt tên trước)*
                                          └─ Loki (proxy theo request_id)*
oauth2-proxy* (tùy chọn, trước nginx)      * = mới trong v2
```

## 6. API backend còn thiếu

Trạng thái: **có** = dùng được ngay; **một phần** = có dữ liệu nhưng thiếu trường/hình dạng; **thiếu** = phải làm.

| Endpoint / thay đổi | Mục đích | Trạng thái | Story | Quyền |
|---|---|---|---|---|
| `GET /v1/requests/{id}?detail=true` | DAG, swimlane, inspector cho Phase A (dựng ở client từ `depends_on`, `transitions`) | có | CM-1..4, TR-3 | read |
| `GET /v1/requests/{id}/events` | Cập nhật trực tiếp | có | CM-4 | read |
| Thêm `trace_id`, `replans`, timing từng attempt vào RequestView | Deep-link Jaeger, swimlane chính xác khi retry | một phần | TR-1, CM-2 | read |
| Thêm `brief` (goal rút gọn, role, done_when) và `handoff` (dependency nào đầy đủ/tóm tắt, bytes, số `read_result`) vào job detail | Xem đúng điều Worker được nói | thiếu | CM-3, CM-7 | read |
| Lưu verdict reviewer + event `job.reviewed` | Thấy rework/fail | thiếu | CM-6 | read |
| `GET /v1/agents/{agent_id}` | Chi tiết một agent (card, cấu hình hash, version) | thiếu | AG-2 | read (theo Req 2.6) |
| `GET /v1/admin/agents/{agent_id}/jobs` | Job gần nhất của agent | thiếu | AG-2 | operator |
| `GET /v1/admin/capabilities` | Capability catalog: card, worker, queue depth | một phần (card trong registry, depth chỉ có ở metric) | AG-4 | operator |
| `GET /v1/admin/events` (SSE) | Live feed toàn hệ thống | thiếu | CM-5 | admin (tenant) / operator (tất cả) |
| `GET /v1/requests` thêm lọc `capability`, `worker`, `error`, tìm theo id | Tìm kiếm | một phần | TR-4 | read |
| `GET /v1/admin/metrics?name=...` | Số liệu đặt tên trước từ Prometheus | thiếu | AG-2, AG-4, QL-2 | operator |
| `GET /v1/admin/logs?request_id=&agent_id=` | Log từ Loki | thiếu | LG-1, LG-2 | admin / operator |
| `GET /v1/admin/audit` | Audit truy vấn được | thiếu | AC-2 | admin / operator |
| `GET /v1/admin/config/{role}` | Cấu hình hiệu lực đã redact (agent đăng snapshot lúc khởi động) | thiếu | AG-5, CF-1, CF-2 | operator |
| `GET/PUT /v1/admin/tenants/{t}/settings` | Sửa tenant settings | thiếu (phụ thuộc Q2) | CF-3 | operator |
| `POST/DELETE /v1/admin/keys` | Quản lý key | thiếu (phụ thuộc Q2) | AC-3 | operator |
| `GET /v1/admin/eval-runs` | Kết quả eval | thiếu (hiện là file trong `docs/benchmarks/`) | QL-1 | read |

Mỗi endpoint mới phải: có dòng trong `ROUTE_SCOPES`, tuân `can_see` (tenant khác trả như không tồn tại), bị rate limit
như mọi `/v1`, có test contract, và nếu đụng state thì đi qua Lua script như mọi thay đổi khác.

## 7. Cấu trúc màn hình và wireframe

### 7.1 Navigation

```text
Overview
Requests ─► Request detail ─┬─ Summary (hiện có)
                            ├─ Flow (DAG)            [A]
                            ├─ Timeline (swimlane)   [A]
                            ├─ Messages (inspector)  [A]
                            ├─ Logs                  [C]
                            └─ Trace ↗ Jaeger        [C]
Live feed                                            [B]
Agents ─► Agent detail (Overview, Jobs, Config, Logs) [B, D]
Capabilities                                         [B]
Dead letters (hiện có)
Usage & cost (hiện có)
Quality (eval runs, reviewer stats)                  [E]
Admin ─┬─ Audit log                                  [D]
       ├─ Configuration                              [D]
       └─ Tenants & keys                             [D]
```

### 7.2 Overview (bổ sung)

```text
┌ Health: Gateway ● Redis ● Transport ●     Tenant: [All ▾]                 ┐
│ [Agents 12 / 1 stale] [Running 7] [Queue 23 ▲] [Failed 24h 2.1%] [Cost 24h $3.40] │
├───────────────────────────────┬────────────────────────────────────────────┤
│ Capability pressure           │ Live feed (rút gọn, 10 dòng)              │
│ research  ████████░░ 8 queued │ 10:02 req 7f3.. job.transition J2 ▶ OK    │
│ code      ██░░░░░░░░ 0 worker!│ 10:02 req 9a1.. request.replanned         │
│ writing   ███░░░░░░░ 2 queued │ ...                    [Mở Live feed →]  │
├───────────────────────────────┴────────────────────────────────────────────┤
│ Requests cần chú ý: Failed / reviewer fail / budget exceeded (5 gần nhất)  │
└────────────────────────────────────────────────────────────────────────────┘
```

### 7.3 Request detail: Flow

```text
┌ Request 7f3c…  ● Running  priority high  replans 1  tokens 18.2k  $0.12  [Cancel] [Trace ↗] ┐
│ Tabs: Summary | Flow | Timeline | Messages | Logs                                         │
├───────────────────────────────────────────────────────┬───────────────────────────────────┤
│   ┌────────┐      ┌────────┐                          │ J3 · writing · worker w-2         │
│   │J1 ✓    │─────►│J3 ⟳ 2 │──┐   ┌─────────┐         │ attempt 2 · rework 1 (reviewer)    │
│   │research│      │writing │  ├──►│Summary  │         │ Brief: role, done_when (3)        │
│   └────────┘  ┌──►└────────┘  │   └─────────┘         │ Input: J1 đầy đủ, J2 tóm tắt ✂    │
│   ┌────────┐  │                │                       │ Output: 3.1k tokens · 12.4 s      │
│   │J2 ✓    │──┘   (J2' replan, mờ)                    │ [Xem instruction] [Xem kết quả]   │
│   │analysis│                                          │ Feedback reviewer: "…"            │
│   └────────┘                                          │                                   │
└───────────────────────────────────────────────────────┴───────────────────────────────────┘
```

### 7.4 Request detail: Timeline (swimlane)

```text
           0s        10s        20s        30s        40s
Manager    ▮plan                    ▮review J3 ✗   ▮review ✓ ▮summary
w-1        ├──J1 research──┤
w-3        ├────J2 analysis────┤
w-2                          ├──J3 writing──┤  ├─J3 rework─┤
```

### 7.5 Live feed

```text
┌ Lọc: tenant [All▾] capability [▾] loại [job.transition, request.* ▾] trạng thái [▾]  [⏸ Tạm dừng] ┐
│ 10:02:11.204  acme   7f3c…  job.transition  J3  Dispatched → Succeeded  w-2  12.4 s                 │
│ 10:02:10.981  acme   9a1d…  request.replanned  failed: J2  new: J2'                                 │
│ 10:02:09.003  beta   44e0…  request.failed  budget_exceeded                                         │
└──────────────────────────────────────────────────────── giữ 2.000 dòng gần nhất, cuộn ảo ──────────┘
```

### 7.6 Agent detail

```text
┌ w-2 · worker · host node-3 · ● Available · heartbeat 2 s trước · in-flight 3/4 · [Drain] ┐
│ Tabs: Overview | Jobs | Config | Logs                                                    │
│ Capabilities: writing — "Viết và biên tập văn bản dài…" · research — "…"                 │
│ Job/phút ▁▃▅▇▅  p95 12 s  lỗi 1h 0.8%  fallback model 2                                   │
│ Jobs gần nhất: request · job · capability · kết quả · thời lượng · tokens                │
└──────────────────────────────────────────────────────────────────────────────────────────┘
```

### 7.7 Admin: Audit log

```text
┌ Lọc: tenant [▾] action [▾] kết quả [2xx/4xx/5xx] thời gian [24h▾] ┐
│ 09:58  operator  fp:ab12…  POST /v1/admin/agents/{id}/drain  w-2  202 │
│ 09:40  acme      fp:77cd…  POST /v1/admin/dlq/{id}/replay   d-91  409 request_terminal │
└────────────────────────────────────────────────────────────────────┘
```

## 8. Lộ trình theo phase

Ước lượng là tuần-người cho một người quen repo, đã gồm test; là phỏng đoán ban đầu.

### Phase A: Communication view, không cần backend (≈ 2 tuần)

- Tab Flow (DAG, React Flow, lazy-load), Timeline (swimlane SVG), Messages (inspector) trong Request detail, cập nhật
  qua SSE hiện có. Ô root cause khi Request thất bại. Chỉnh UX drain/replay (xác nhận có ngữ cảnh).
- Thoát phase: với một Request 10 Job có retry và replan, cả ba tab đúng với `?detail=true`; test component + 2 luồng
  Playwright mới; bundle trang Overview không tăng quá 5%.

### Phase B: Agents và fleet (≈ 3 tuần)

- Backend: `GET /v1/agents/{id}`, `GET /v1/admin/agents/{id}/jobs`, `GET /v1/admin/capabilities`,
  `GET /v1/admin/events` + Lua twin `das:events:global`, lọc mới cho `GET /v1/requests`, `GET /v1/admin/metrics`
  (truy vấn đặt tên trước).
- Frontend: Agent detail, Capabilities, Live feed, tìm kiếm Request, Overview bổ sung.
- Thoát phase: e2e Compose có stream toàn cục chạy qua 2 Gateway; tenant admin không thấy event tenant khác (test tenancy
  e2e có biến thể hỏng tương ứng); `test_console_static.py` xanh.

### Phase C: Trace và debug (≈ 3 tuần)

- Backend: lưu verdict + `job.reviewed`; `brief` và `handoff` trong job detail; `trace_id` trong RequestView; Loki trong
  observability stack + `GET /v1/admin/logs`.
- Frontend: badge review, cạnh handoff, tab Logs, nút Trace, chi tiết LLM call.
- Thoát phase: wire-format baseline vẫn byte-identical cho dispatch không có field mới; không secret nào xuất hiện trong
  log/payload trả về (test redaction).

### Phase D: Cấu hình, audit, quyền (≈ 3–5 tuần, tùy Q2)

- Audit vào Redis stream + `GET /v1/admin/audit`; snapshot cấu hình đã redact + `GET /v1/admin/config/{role}`;
  oauth2-proxy tùy chọn. Nếu Q2 chọn Redis: tenant settings và key qua API, có diff, audit và rollback.
- Thoát phase: mọi thao tác ghi đều có audit truy vấn được; review bảo mật (secret, CSRF với cookie SSO, phân quyền).

### Phase E: Chất lượng và hoàn thiện (≈ 2 tuần)

- Trang Quality (eval runs, reviewer stats), so sánh hai Request, a11y (WCAG 2.2 AA cho các trang chính), tối ưu hiệu
  năng, Helm chart cho console (hiện chưa có).

Tổng ước lượng: khoảng 13–15 tuần-người. Có thể dừng sau A hoặc B mà vẫn có giá trị riêng.

## 9. Yêu cầu phi chức năng

- **Bảo mật**: key chỉ trong `sessionStorage` (giữ nguyên); nếu thêm SSO bằng cookie thì phải có chống CSRF cho mọi
  POST/PUT. Nội dung prompt và kết quả là dữ liệu không tin cậy: không render HTML/Markdown thô; nếu render Markdown thì
  qua thư viện sanitize và có test. Mọi endpoint mới tuân `can_see`.
- **Multi-tenancy**: mọi stream/index mới có twin theo tenant; Operator chọn tenant bằng picker có sẵn.
- **Hiệu năng**: trang Request detail mở < 1 s với 50 Job; live feed chịu 50 event/s mà không giật (cuộn ảo, gộp cập
  nhật mỗi 250 ms); số kết nối SSE mỗi tab ≤ 2.
- **Độ bền**: Gateway mất kết nối không đăng xuất (giữ hành vi hiện tại); stream resume bằng `Last-Event-ID`.
- **A11y**: điều hướng bàn phím trong đồ thị (Tab qua node, Enter mở inspector), màu trạng thái có thêm icon/nhãn.
- **Test**: giữ ngưỡng coverage hiện có; mỗi trang mới có test component với gateway stub và mock gateway e2e được mở
  rộng; backend theo đúng quy ước spec `.kiro/specs/` (requirements/design/tasks, trích số Req trong code).

## 10. Rủi ro

| Rủi ro | Ảnh hưởng | Giảm thiểu |
|---|---|---|
| Thêm field vào state/event làm vỡ wire-format baseline | Hỏng tương thích rolling upgrade | Field optional, bỏ khi rỗng; chạy test baseline; ghi trong `docs/upgrading.md` |
| Stream toàn cục làm tăng tải Redis | Chậm đường ghi chính | `MAXLEN` nhỏ, ghi trong cùng Lua (không thêm round-trip), đo bằng `das loadtest` trước/sau |
| Lộ dữ liệu giữa tenant qua feed/log/metric | Sự cố bảo mật | Twin key theo tenant, test biến thể hỏng trong tenancy e2e, truy vấn Prometheus đặt tên trước |
| Kết quả LLM chứa nội dung độc hại (XSS) | Chiếm phiên | Không render HTML, CSP hiện có, test cấm `dangerouslySetInnerHTML` |
| Quản lý key/cấu hình qua UI mâu thuẫn với GitOps (Helm/YAML) | Hai nguồn sự thật | Quyết định Q2 trước Phase D; mặc định chỉ đọc |
| Đồ thị lớn khó đọc | UX kém | Gộp node theo wave, thu gọn Job đã xong, mini-map |
| Phase 8 (P2/P3) còn thay đổi mô hình collaboration | UI phải sửa lại | Làm Phase C sau khi P2 ổn định; UI dựa trên event/field có version |

## 11. Câu hỏi mở cho Neo

1. **Q1. Phạm vi "quản lý agent"**: chỉ quan sát + drain (như hiện tại), hay muốn UI điều khiển scale/khởi động agent
   (cần tích hợp Kubernetes API hoặc Compose, phức tạp hơn nhiều)? Đề xuất: chỉ quan sát + drain trong v2.
2. **Q2. Nguồn sự thật cho tenant, key, cấu hình**: giữ trong YAML/env (UI chỉ đọc) hay chuyển tenant settings và key
   vào Redis để sửa qua UI? Đề xuất: chỉ đọc trong v2, quyết lại sau Phase C.
3. **Q3. Đăng nhập**: API key là đủ, hay cần SSO (Google/GitHub/OIDC công ty)?
4. **Q4. Logs**: chấp nhận thêm Loki vào observability stack không?
5. **Q5. Người dùng chính**: chủ yếu là bạn (debug collaboration) hay sẽ có team vận hành/khách hàng tenant? Câu trả lời
   đổi thứ tự ưu tiên giữa Phase B (vận hành) và Phase C (debug).
6. **Q6. Ngôn ngữ UI**: giữ tiếng Anh như hiện tại, hay thêm tiếng Việt (i18n)?
7. **Q7. Thứ tự với Phase 8**: làm Phase A song song với P2/P3 của Phase 8, hay đợi Phase 8 ổn định?
