# Kế hoạch: DAS Console v2, UI admin để quản lý agents và communication

Trạng thái: **bản nháp để Neo duyệt** (2026-12-09, cập nhật cùng ngày sau quyết định Q1 và Q2: UI **có điều khiển**
đội agent, và cấu hình/tenant/key **chuyển sang Redis**). Đây là tài liệu kế hoạch, chưa có code UI. Mọi nhận định về hiện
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
| C | Trace và debug: verdict của reviewer, brief, handoff, LLM call, liên kết Jaeger | Có (lưu verdict, brief, handoff, LLM call, trace_id; không Loki, xem Q4) |
| D | Config_Store trong Redis: cấu hình, tenant, key sửa được trên UI (có version, diff, rollback, audit) | Có, thay đổi lớn nhất về state |
| E | Điều khiển đội agent: scale worker pool, đổi concurrency, restart, tạm dừng capability | Có (Fleet_Controller mới) |
| F | Chất lượng: kết quả eval, xu hướng, so sánh hai Request; hoàn thiện a11y, hiệu năng, Helm cho console | Có (ít: lưu eval run trong Redis, truy vấn Prometheus theo ngày) |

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
- Agent **không được tạo qua API**: nó sinh ra khi chạy `das run --config <yaml>` (Compose, Helm). Helm chart đã có
  khái niệm **worker pool**: mỗi phần tử `workers:` trong `deploy/helm/das/values.yaml` là một Deployment với bộ
  capability riêng, có thể kèm KEDA (`templates/keda.yaml`). Theo quyết định Q1, v2 thêm **điều khiển** thật: scale
  pool, đổi concurrency, restart, tạm dừng capability (mục 5.5). Pool là đơn vị điều khiển, không phải từng process.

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
tích hợp Jaeger/Prometheus ở mức deep-link hoặc proxy chỉ đọc (Loki chỉ nếu làm bước tùy chọn C8, xem Q4), **Config_Store trong Redis** (cấu hình, tenant,
key) và **Fleet_Controller** điều khiển worker pool trên Kubernetes.

**Ngoài phạm vi (v2)**: thay Grafana (vẫn dùng cho lịch sử metric dài hạn); IDE chỉnh prompt/plan; tự viết thuật toán
autoscaling (dùng KEDA có sẵn, UI chỉ chỉnh min/max); lưu secret của LLM provider dạng rõ trong Redis; console
multi-cluster; app mobile.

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
| AG-7 | Là operator, tôi scale một worker pool | Đặt replicas (hoặc KEDA min/max); UI hiện desired vs actual đến khi khớp; giảm replicas thì drain trước, không giết Job đang chạy; có xác nhận và audit | E |
| AG-8 | Là operator, tôi đổi concurrency của worker/pool mà không restart | Giá trị mới áp dụng ≤ 1 heartbeat; `in_flight` vượt giới hạn mới thì chỉ ngừng nhận Job, không hủy | E |
| AG-9 | Là operator, tôi restart một agent hoặc rolling restart một pool | Drain → chờ `in_flight = 0` (có timeout) → process thoát → orchestrator khởi động lại; tiến trình hiện từng bước | E |
| AG-10 | Là operator, tôi tạm dừng một capability | Manager ngừng dispatch Job mới của capability đó (Job chờ, không fail ngay); bỏ tạm dừng thì chạy tiếp; banner cảnh báo trên Overview | E |
| AG-11 | Là operator, tôi tạo/sửa/xóa một worker pool | Chọn capability, model theo capability, concurrency, replicas; Fleet_Controller tạo Deployment từ template của chart; xóa pool thì drain hết trước | E |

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
| CM-8 | Là developer, tôi so sánh hai lần chạy cùng prompt | Diff số Job, token, thời gian, verdict, final summary (side-by-side) | F |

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
| LG-1 | Xem log liên quan một Request | Tab Logs trong Request detail, lọc theo level/role; dữ liệu từ Loki (đề xuất) theo `request_id`; secret đã redact sẵn ở nguồn | C8 (tùy chọn) |
| LG-2 | Xem log một agent | Tab Logs trong Agent detail, tail trực tiếp | C8 (tùy chọn) |

Quyết định Q4 (2027-01-01): chưa thêm Loki, nên LG-1 và LG-2 không thuộc Phase C. Trong lúc chờ, tab Summary của
Request detail hiện cho Operator lệnh lọc log theo `request_id` trên Compose và Kubernetes để copy. Nếu sau này cần tab
Logs thì làm bước tùy chọn C8 (Req 11 của `.kiro/specs/das-trace-debug/`).

### 4.5 Cấu hình (CF)

| Mã | Story | Tiêu chí chấp nhận | P |
|---|---|---|---|
| CF-1 | Xem cấu hình hiệu lực mỗi role/agent | Secret luôn là `***`; hiện nguồn của từng giá trị (env / Redis vN / file / default) | D |
| CF-2 | Sửa cấu hình động (limits, review policy, brief, handoff, Price_Table, model theo capability, client limits) | Form sinh từ schema pydantic; validate ở Gateway bằng chính `validate_config`; diff trước khi lưu; lưu thành version mới; agent áp dụng ≤ 1 heartbeat; field cần restart được đánh dấu và gợi ý restart (AG-9) | D |
| CF-3 | Sửa tenant settings (quota, max_priority, default_budget, rate limit) | Như CF-2, phạm vi một tenant; tenant admin chỉ xem, operator sửa (xem Q9) | D |
| CF-4 | Xem lịch sử và rollback | Danh sách version (ai, lúc nào, ghi chú), diff giữa hai version, rollback = tạo version mới bằng nội dung cũ | D |
| CF-5 | Hai người sửa cùng lúc không ghi đè nhau | Ghi kèm version đang xem (`If-Match`); lệch version trả 409 và UI hiện diff để gộp | D |
| CF-6 | Xuất/nhập cấu hình | `das config export` ra YAML để backup/GitOps; `das config import` để seed Redis lần đầu từ YAML hiện có | D |

### 4.6 Quyền và audit (AC)

| Mã | Story | Tiêu chí chấp nhận | P |
|---|---|---|---|
| AC-1 | Console chỉ hiện điều key được làm | Giữ cơ chế probe hiện có; nút bị ẩn chứ không disable khi thiếu quyền; 403 hiện thông báo rõ | A |
| AC-2 | Xem audit log | Bảng audit (ai: fingerprint/tenant, làm gì, target, kết quả, lúc nào); lọc; tenant admin chỉ thấy tenant mình | D |
| AC-3 | Quản lý tenant và key | Tạo tenant; tạo/thu hồi/xoay key, gán scope; giá trị key chỉ hiện **một lần** lúc tạo, Redis chỉ lưu hash; thu hồi có hiệu lực ở mọi Gateway ≤ 5 s; xoay key cho phép hai key song song trong thời gian chồng lấn | D |
| AC-4 | Đăng nhập SSO | OIDC qua oauth2-proxy trước nginx, map group → Operator/tenant; vẫn hỗ trợ API key | D |

### 4.7 Chất lượng (QL)

| Mã | Story | Tiêu chí chấp nhận | P |
|---|---|---|---|
| QL-1 | Xem kết quả `das eval-answers` | Bảng các run: điểm DAS vs Single, token, thời gian; drill-down theo task | F |
| QL-2 | Xem xu hướng chất lượng vận hành | Tỉ lệ rework/fail của reviewer, truncation, fallback theo ngày (từ Prometheus) | F |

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
- **Logs** (quyết định Q4, 2027-01-01): **không thêm kho log** trong Phase C. Thứ developer cần để debug cộng tác
  (verdict, brief, handoff, LLM call) là dữ liệu có cấu trúc, lưu trong Redis theo Request qua Lua như mọi state khác,
  cộng nút mở trace Jaeger. Kế hoạch cũ (Loki + Promtail trong `deploy/`) bị bỏ vì thêm một dịch vụ có state vào cả
  Compose lẫn Helm, và ở Compose collector phải đọc Docker socket, đúng loại quyền root trên host đã tránh ở Q8. Nếu sau
  này cần tab Logs: bước tùy chọn C8, Loki tùy chọn, agent đẩy log qua OTLP khi có `logging.otlp_endpoint`, Gateway
  proxy bằng truy vấn đặt tên trước khi có `gateway.loki_url` (503 khi chưa đặt, như metrics), không collector, không
  quyền host.
- **Audit**: ngoài dòng log, `AuditMiddleware` ghi thêm vào Redis stream `das:audit` (+ twin theo tenant) có retention.

### 5.4 Config_Store trong Redis (quyết định Q2)

Hiện tại `das/config/loader.py` đọc env > file > default, và key nằm trong `api_keys` / `admin_api_keys` (env hoặc
`secrets_file`), tenant claim key qua fingerprint (`das/tenancy/directory.py`). Đề xuất:

- **Thứ tự ưu tiên mới**: env > **Redis (version đang active)** > file > default. Env vẫn thắng để có lối thoát khẩn
  cấp; UI hiển thị rõ khi một giá trị bị env ghi đè (sửa trên UI sẽ không có tác dụng).
- **Bootstrap giữ ở env/file**: kết nối Redis, transport, role, cổng, và mọi secret của LLM provider. Trong Redis chỉ
  lưu **tham chiếu** tên secret (`secret_ref`), không lưu giá trị. Admin key ban đầu (break-glass) vẫn ở env.
- **Mô hình dữ liệu** (key mới, ghi qua Lua có kiểm tra version):
  - `das:config:{scope}:v{n}`: tài liệu JSON đã validate; `scope` là `global`, `role:{manager|worker|gateway}`,
    `pool:{name}`, `tenant:{t}`.
  - `das:config:{scope}:active` → số version; `das:config:{scope}:history` (danh sách có người sửa, lúc nào, ghi chú).
  - `das:tenants` (tập tenant) và `das:tenant:{t}:settings` trỏ tới version tenant.
  - `das:keys:{hash}` → `{tenant, scopes, fingerprint, created_at, expires_at, revoked}`; hash là SHA-256 của key
    (key sinh ngẫu nhiên ≥ 256 bit nên không cần salt chậm). Gateway tra hash của key nhận được; giữ fingerprint như
    hiện tại cho log và index.
- **Áp dụng nóng**: mỗi field trong schema được gắn nhãn `hot` hoặc `restart`. Agent theo dõi `active` (pub/sub + kiểm
  tra lại mỗi heartbeat để không mất thông báo), nạp version mới, validate lại, áp dụng field `hot`; ghi
  `config_version` đang chạy vào bản ghi registry, nên UI thấy agent nào còn chạy version cũ.
- **An toàn**: ghi chỉ qua Gateway (operator), validate bằng `validate_config` trước khi commit; mỗi lần ghi là một
  audit entry; rollback = version mới. Gateway cache key trong bộ nhớ có TTL ngắn + pub/sub để thu hồi nhanh.
- **Di trú**: `das config import --from deploy/config/*.yaml` seed lần đầu; nếu Redis chưa có config thì hành vi giữ
  nguyên như hôm nay (chỉ env/file), nên rollback phiên bản DAS không mất gì.

### 5.5 Fleet_Controller (quyết định Q1)

Điều khiển cần quyền với orchestrator. Không đưa quyền đó vào Gateway; thay vào đó thêm một thành phần riêng:

- **Desired state trong Redis**: UI → Gateway ghi `das:fleet:pool:{name}` = `{replicas, keda_min, keda_max,
  concurrency, capabilities, paused}` (có version, audit). Gateway không gọi Kubernetes.
- **`das controller`** (role mới, 1 replica có leader lease giống Manager) đọc desired state và **reconcile**: patch
  subresource `scale` của Deployment (hoặc ScaledObject của KEDA), tạo/xóa Deployment pool từ template của chart, rolling
  restart bằng annotation. ServiceAccount của nó chỉ có quyền trong namespace của DAS, chỉ trên Deployment/ScaledObject
  có label `app.kubernetes.io/part-of=das`.
- **Điều khiển không cần orchestrator** đi thẳng qua registry/Redis, chạy được cả trên Compose: concurrency (worker
  đọc giới hạn mới ở heartbeat), tạm dừng capability (Manager kiểm tra cờ `das:capability:{c}:paused` trước khi
  dispatch), drain/undrain (đã có), restart mềm (cờ `restart_requested`: worker drain rồi thoát với exit code 0 để
  orchestrator khởi động lại).
- **Scale xuống an toàn**: controller drain đúng số worker sẽ bị bỏ (chọn worker `in_flight` thấp nhất), chờ
  `in_flight = 0` hoặc timeout, rồi mới giảm replicas. Kubernetes không cho chọn pod bị xóa, nên dùng
  `controller.kubernetes.io/pod-deletion-cost` trên pod đã drain.
- **Compose**: chỉ các điều khiển không cần orchestrator. Scale qua Docker socket bị loại vì cấp quyền root trên host
  (xem Q8).
- **Trạng thái hiển thị**: controller ghi `observed` (replicas sẵn sàng, lỗi reconcile gần nhất) cạnh `desired`, UI
  hiện "đang hội tụ" cho đến khi khớp.

### 5.6 Sơ đồ

```text
Trình duyệt (Console v2: React, CoreUI, React Flow)
     │  same-origin
     ▼
nginx (console image) ──/v1, /healthz──► Gateway (FastAPI)
                                          ├─ Redis: requests, jobs, events/{id}, events:global*, audit*, agent index*
                                          │        config:{scope}*, keys:{hash}*, fleet:pool:{name}*
                                          ├─ Prometheus (proxy truy vấn đặt tên trước)*
                                          └─ Loki (proxy theo request_id)* (chỉ khi làm C8, xem Q4)
Manager / Worker ── đọc config active*, cờ pause/restart/concurrency* từ Redis
das controller* ── đọc fleet desired state ── Kubernetes API (scale, Deployment, KEDA)
oauth2-proxy* (tùy chọn, trước nginx)      * = mới trong v2
```

## 6. API backend còn thiếu

Trạng thái (cập nhật 2027-01-02, sau Phase C; chữ trong ngoặc là phase đã làm): **có** = dùng được ngay; **một phần** =
có dữ liệu nhưng thiếu trường/hình dạng; **thiếu** = phải làm.

| Endpoint / thay đổi | Mục đích | Trạng thái | Story | Quyền |
|---|---|---|---|---|
| `GET /v1/requests/{id}?detail=true` | DAG, swimlane, inspector cho Phase A (dựng ở client từ `depends_on`, `transitions`) | có | CM-1..4, TR-3 | read |
| `GET /v1/requests/{id}/events` | Cập nhật trực tiếp | có | CM-4 | read |
| Thêm `trace_id`, `replans`, timing từng attempt vào RequestView | Deep-link Jaeger, swimlane chính xác khi retry | có (`replans`, `transitions[].at` từ trước; `trace_id`, `trace_sampled`, `trace_url` ở C1) | TR-1, CM-2 | read |
| Thêm `brief` (goal rút gọn, role, done_when) và `handoff` (dependency nào đầy đủ/tóm tắt, bytes, số `read_result`) vào job detail | Xem đúng điều Worker được nói | có (C3; LLM call ở C4) | CM-3, CM-7 | read |
| Lưu verdict reviewer + event `job.reviewed` | Thấy rework/fail | có (C2) | CM-6 | read |
| `GET /v1/agents/{agent_id}` | Chi tiết một agent (card, cấu hình hash, version) | có (B) | AG-2 | read (theo Req 2.6) |
| `GET /v1/admin/agents/{agent_id}/jobs` | Job gần nhất của agent | có (B) | AG-2 | operator |
| `GET /v1/admin/capabilities` | Capability catalog: card, worker, queue depth | có (B; depth từ Prometheus khi có `gateway.prometheus_url`) | AG-4 | operator |
| `GET /v1/admin/events` (SSE) | Live feed toàn hệ thống | có (B) | CM-5 | admin (tenant) / operator (tất cả) |
| `GET /v1/requests` thêm lọc `capability`, `worker`, `error`, tìm theo id | Tìm kiếm | một phần (B: chỉ mở theo id; lọc là nợ của Phase B, ngoài Phase F theo Q-F4) | TR-4 | read |
| `GET /v1/admin/metrics?name=...` | Số liệu đặt tên trước từ Prometheus | có (B, truy vấn tức thời); theo ngày `range=7d\|30d` ở F1 | AG-2, AG-4, QL-2 | operator |
| `GET /v1/admin/logs?request_id=&agent_id=` | Log từ Loki | không làm trong Phase C (Q4); chỉ nếu làm C8 | LG-1, LG-2 | admin / operator |
| `GET /v1/admin/audit` | Audit truy vấn được | có (D1) | AC-2 | admin / operator |
| `GET /v1/admin/config/{scope}` (`?version=`), `PUT` (với `If-Match`) | Đọc/ghi cấu hình theo scope, có version | có (D2) | CF-1, CF-2, CF-5 | operator |
| `GET /v1/admin/config/{scope}/history`, `POST .../rollback` | Lịch sử, diff, rollback | có (D2) | CF-4 | operator |
| `GET /v1/admin/config/schema` | JSON Schema + nhãn `hot`/`restart` để sinh form | có (D2) | CF-2 | operator |
| `GET /v1/admin/agents/{id}/config` | Cấu hình hiệu lực + nguồn từng giá trị + `config_version` đang chạy | có (D2) | AG-5, CF-1 | operator |
| `GET/POST /v1/admin/tenants`, `GET/PUT /v1/admin/tenants/{t}/settings` | Tenant và settings | có (D3) | CF-3, AC-3 | operator (admin đọc tenant mình) |
| `GET/POST /v1/admin/keys`, `POST /v1/admin/keys/{fp}/revoke`, `POST .../rotate` | Quản lý key | có (D3) | AC-3 | operator; admin trong tenant mình (xem Q9) |
| `GET/POST /v1/admin/pools`, `GET/PUT/DELETE /v1/admin/pools/{name}` | Worker pool: desired + observed | có `GET`, `GET/PUT {name}` (E2a); tạo và xóa pool không làm (E2c, 2026-12-24) | AG-7, AG-11 | operator |
| `POST /v1/admin/pools/{name}/restart`, `POST /v1/admin/agents/{id}/restart` | Restart mềm / rolling | có (E1, E2a) | AG-9 | operator |
| `PUT /v1/admin/agents/{id}/concurrency` | Đổi concurrency nóng | có (E1) | AG-8 | operator |
| `POST /v1/admin/capabilities/{c}/pause`, `/resume` | Tạm dừng capability | có (E1) | AG-10 | operator |
| `POST /v1/admin/eval-runs`, `GET /v1/admin/eval-runs`, `GET`/`DELETE /v1/admin/eval-runs/{id}` | Kết quả eval | có (F2) | QL-1 | operator (Q-F2) |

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
                            ├─ Logs                  [C8, tùy chọn]
                            └─ Trace ↗ Jaeger        [C]
Live feed                                            [B]
Agents ─► Agent detail (Overview, Jobs, Config, Logs) [B, D]
Worker pools ─► Pool detail (scale, restart, config)  [E]
Capabilities (kèm pause/resume)                      [B, E]
Dead letters (hiện có)
Usage & cost (hiện có)
Quality (eval runs, reviewer stats)                  [F]
Compare (hai Request, mở từ Request detail)          [F]
Admin ─┬─ Audit log                                  [D]
       ├─ Configuration (scope, form, diff, history) [D]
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

### 7.7 Worker pools

```text
┌ Worker pools                                                                      ┐
│ Pool       Capabilities        Desired  Ready  KEDA      Concurrency  Trạng thái  │
│ research   research, analysis  4        4      2–8       4            ● Ổn định   │
│ writing    writing             3 → 1    2      —         2            ◐ Đang drain 1 worker (Job còn 1) │
│ code       code                2        2      —         1            ⏸ capability code tạm dừng │
│ [Scale] [Rolling restart] [Sửa] [Tạm dừng capability]                                  │
└──────────────────────────────────────────────────────────────────────────────────┘
```

### 7.8 Admin: Configuration

```text
┌ Scope: [role:worker ▾]   Active v17 (Neo, 09:12, "tăng handoff_bytes")   [Lịch sử] ┐
│ limits.max_attempts      [ 3 ]        hot                                         │
│ worker.handoff_bytes     [ 8192 ]     hot      (v16: 6144)                         │
│ llm.model                [ gemma… ]   restart  ⚠ bị env ghi đè: DAS__LLM__MODEL     │
│ llm.api_key              secret_ref: llm-key   (giá trị không bao giờ hiển thị)     │
├───────────────────────────────────────────────────────────────────────────────────┤
│ Diff so với v17: 1 thay đổi        Ghi chú: [__________]   [Hủy] [Lưu thành v18]  │
│ Agent đang chạy: v17 ×9, v16 ×1 (w-7, chờ restart)                                │
└───────────────────────────────────────────────────────────────────────────────────┘
```

### 7.9 Admin: Audit log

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
- Trạng thái (2026-12-10, branch `feat/console-phase-b-fleet`): đã làm mọi endpoint trên trừ lọc mới của
  `GET /v1/requests` (chỉ có ô mở Request theo id; lọc theo capability/worker/lỗi cần index mới, để sau). Stream toàn
  cục do `append_event` trong `_common.lua` ghi; index Job theo agent `das:agentjobs:{id}` ghi trong `apply_transition`
  khi lưu Job_Result. Còn thiếu so với tiêu chí thoát: e2e Compose 2 Gateway và biến thể hỏng trong tenancy e2e (đã có
  unit test cách ly tenant qua Gateway thật + fakeredis).

### Phase C: Trace và debug (≈ 18–20 ngày-người, khoảng 4 tuần)

Trạng thái (2027-01-02): **xong**, C0 đến C6 đã merge (#25 đến #31). C8 (tab Logs với Loki) không làm.

- Quyết định Q4 (2027-01-01): **chưa thêm Loki**. Phase C dựng từ dữ liệu có cấu trúc trong Redis cộng liên kết Jaeger,
  không thêm dịch vụ nào vào Compose hay Helm. Phân tích và so sánh bốn lựa chọn: Claude Doc "DAS: chốt Q4 (Loki) và kế
  hoạch Phase C".
- Spec: `.kiro/specs/das-trace-debug/` (requirements, design, tasks). Mỗi bước một PR:
  - C0: spec và ghi quyết định Q4 vào tài liệu này.
  - C1: `trace_id`, `trace_sampled` trong RequestView; `gateway.trace_url` dạng mẫu có `{trace_id}`, link chỉ cho Operator;
    nút "Open trace" (TR-1). ≈ 2 ngày.
  - C2: lưu verdict của reviewer theo từng lần (`das:req:{rid}:reviews`) và event `job.reviewed`, ghi trong cùng
    `apply_transition` với việc áp dụng verdict (CM-6). ≈ 3 ngày.
  - C3: brief (`das:req:{rid}:briefs`, dựng lại từ prompt và plan đã lưu) và Handoff_Report do Worker báo trong
    Job_Result, Manager tách ra lưu vào `das:req:{rid}:debug` (CM-3, CM-7). ≈ 3–4 ngày.
  - C4: tóm tắt từng LLM call của Job (model, fallback, token, cost theo Price_Table, thời lượng, retry, tool call), tối
    đa 32 call mỗi lần (TR-2). ≈ 3 ngày.
  - C5: console: badge review trên node DAG, brief, handoff, bảng LLM call trong inspector, nhãn cạnh handoff, cập nhật
    theo `job.reviewed`, lệnh lọc log để copy trong tab Summary. ≈ 4 ngày.
  - C6: thoát phase và docs. ≈ 2 ngày.
  - C8 (tùy chọn, không thuộc Phase C): tab Logs với Loki tùy chọn qua OTLP (LG-1, LG-2), chỉ làm khi Neo yêu cầu.
- Không đổi bản ghi Job, Job_Result đã lưu hay Job dispatch: dữ liệu mới nằm trong key mới theo Request, nên Manager bản
  cũ vẫn đọc được mọi Request. Thay đổi wire duy nhất là hai field optional của Job_Result, Worker chỉ gửi khi
  `worker.report_debug` bật (Manager bản cũ từ chối field lạ, nên nâng cấp mọi Manager trước). Quyết định D1
  (2027-01-01): `worker.report_debug` mặc định bật; thứ tự nâng cấp ghi trong `docs/upgrading.md`.
- Thoát phase: e2e Compose có một Request bị rework và một handoff bị rút gọn, kiểm qua API; wire-format baseline vẫn
  byte-identical; test redaction chứng minh không secret nào lọt vào view, event hay log; biến thể hỏng trong tenancy
  e2e cho `job.reviewed` và `trace_url`.
- Trạng thái C0 (branch `feat/phase-c0-trace-debug-spec`): spec và cập nhật tài liệu này. Đã merge (#25).
- Trạng thái C1 (branch `feat/phase-c1-trace-link`): `trace_id`, `trace_sampled`, `trace_url` (chỉ Operator, chỉ trace
  được sample) trong RequestView và snapshot SSE, `gateway.trace_url`, dòng Trace trong tab Summary. Đã merge (#26).
- Trạng thái C2 (branch `feat/phase-c2-review-verdicts`): reducer ghi `ReviewRecord` cho mỗi verdict áp dụng,
  `apply_transition` lưu vào `das:req:{rid}:reviews` và phát `job.reviewed` trước transition mà verdict gây ra (chỉ khi
  xóa được marker review); `reviews` trong job detail (`model` chỉ cho Operator). Đã merge (#27).
- Trạng thái C3 (branch `feat/phase-c3-brief-handoff`): driver ghi `BriefRecord` của mỗi dispatch cùng lần ghi
  Dispatched (`das:req:{rid}:briefs`, HSETNX); Worker có `worker.report_debug` (hot, mặc định bật) gửi Handoff_Report
  trong Job_Result, Manager tách ra lưu `das:req:{rid}:debug` chỉ khi kết quả được lưu; `brief`, `handoff` trong job
  detail. Đã merge (#28).
- Trạng thái C4 (branch `feat/phase-c4-llm-calls`): LLMProvider ghi mỗi LLM call (kind, model, fallback, thời gian,
  token, retry, outcome, số tool call) vào log của attempt; Worker gửi tối đa 32 call kèm Job_Result, Manager lưu cùng
  Handoff_Report và từ chối bản ghi quá 32 call hoặc 8 KB; `llm_calls`, `llm_totals` (cost theo Price_Table) và
  `llm_calls_dropped` trong job detail, cùng call review/answer của Manager. Đã merge (#29).
- Trạng thái C5 (branch `feat/phase-c5-console-debug`): node trong tab Flow có badge review (icon và chữ, kèm số lần
  rework), cạnh ghi handoff `full` / `summary ✂` / `head ✂` với số byte bị cắt và số lần đọc; inspector có Reviews,
  Brief, Handoff, bảng LLM call có tổng; mọi event (kể cả `job.reviewed`) làm mới Request; tab Summary có thẻ Logs
  với lệnh lọc log theo `request_id` cho Operator (Compose, Kubernetes).
- Trạng thái C6 (branch `feat/phase-c6-exit-proof`): e2e trong stack Compose có tracing (`test_observability_e2e.py`):
  Request review `all`, Job research bị rework một lần, Job summarize nhận tóm tắt của kết quả dài hơn
  `worker.handoff_bytes`; kiểm qua API hai Review_Record, `job.reviewed` đứng trước transition, Handoff_Report
  `summary`, LLM call có thời lượng, `trace_id` có trong Jaeger. Tenancy e2e có hai test mới (chỉ Operator có
  `trace_url`; Live feed của mỗi tenant chỉ có `job.reviewed` của mình) và hai biến thể hỏng bắt được chúng. Job CI
  `Load_Job` (chỉ chạy tay với `loadtest_base`) đo tải trước C2 (`e4d558f`, C1) và sau C4 trên cùng một runner.
  Docs: `api.md`, `operations.md`, `configuration.md`. Chạy CI tay 53231203339: E2E_Job 68 test xanh, Integration,
  Kind xanh; Load_Job (ramp, 2310 Request, runner GitHub 4 CPU): trước C2 8,9 Request/s hoàn thành, p99 65,1 s,
  27,6 % lỗi; sau C4 10,1 Request/s, p99 61,5 s, 17,0 % lỗi; điểm bão hòa 20 Request/s ở cả hai, `loadtest-compare`
  không thấy regression. Đến 20 Request/s mỗi bước có tối đa 1 % lỗi, nên gần như mọi lỗi ở bước 40 Request/s.

### Phase D: Config_Store, tenant, key, audit (≈ 6–7 tuần)

- Spec mới `.kiro/specs/das-config-store/` (requirements, design với contract Lua, tasks) trước khi code, vì đây là
  thay đổi state lớn nhất từ Phase 5.
- D1: audit vào Redis stream + `GET /v1/admin/audit` (cần trước mọi thao tác ghi mới).
- D2: Config_Store (key, Lua, version, pub/sub), loader thêm tầng Redis, nhãn `hot`/`restart` trên schema, agent áp
  dụng nóng, `das config import/export`, endpoint config + schema + history.
- D3: tenant và key trong Redis, Gateway tra hash, thu hồi nhanh, xoay key; giữ tương thích với key trong env.
- D4: UI Configuration (form từ schema, diff, history, rollback), Tenants & keys, Audit; oauth2-proxy tùy chọn.
- Quyết định 2026-12-10: Q9, Q10, Q11 theo đề xuất (tenant admin tạo/thu hồi key trong tenant mình, settings chỉ
  operator sửa; env > Redis > file > default; 100 version mỗi scope, audit 90 ngày). Spec ở
  `.kiro/specs/das-config-store/`.
- Trạng thái D1 (branch `feat/phase-d1-audit`): `AuditMiddleware` ghi thay đổi admin và lời gọi bị từ chối vào
  `das:audit` + twin theo tenant qua `append_audit.lua` (cắt theo tuổi, `gateway.audit_retention_days`), endpoint
  `GET /v1/admin/audit`, trang Audit log trên console. Trang Audit đã có nên D4 chỉ còn Configuration và Tenants & keys.
  Đã merge (#14).
- Trạng thái D2a (branch `feat/phase-d2-config-store`): Config_Store (`config_put.lua`, 100 version mỗi scope, pub/sub),
  danh sách field lưu được kèm nhãn hot/restart (`das/config/storable.py`), loader thêm tầng Redis lúc khởi động
  (fail-open), endpoint config/schema/history/rollback và cấu hình hiệu lực của từng agent, `das config import/export`.
  Đã merge (#15).
- Trạng thái D2b (branch `feat/phase-d2b-hot-config`): `ConfigWatcher` (pub/sub + kiểm tra mỗi heartbeat) áp dụng field
  `hot` cho agent đang chạy; field `restart` được liệt kê trong `pending_restart` của báo cáo cấu hình. Đã merge (#16).
- Trạng thái D3a (branch `feat/phase-d3-tenants-keys`): tenant tạo lúc chạy (`das:tenants`, settings ở scope
  `tenant:{t}`), Managed_Key `das_` + 256 bit (Redis chỉ giữ SHA-256), `Keyring` trên Gateway (khóa cấu hình trước,
  rồi Redis, cache 5 s, xóa cache khi có `das:keys:changed`/`das:config:changed`), endpoint tenants/keys
  (revoke, rotate), `may_issue` cho tenant admin. Đã merge (#17).
- Trạng thái D3b (branch `feat/phase-d3b-e2e`): tenancy e2e thêm 3 test thoát phase (tenant/key lúc chạy, thu hồi trên
  hai Gateway, field hot và Config_Store rỗng) và 7 biến thể hỏng; sửa lỗi D2a: `client_limits.overrides` lưu trong
  Config_Store không còn phải khớp key trong file. Đã merge (#18).
- Trạng thái D4 (branch `feat/phase-d4-console`): trang Configuration (form sinh từ schema, nhãn hot/restart, field
  bị env ghi đè chỉ đọc, diff trước khi lưu, history + rollback, agent còn chạy version cũ qua
  `GET /v1/admin/config/agents`) và trang Tenants & keys (tạo tenant, settings, cấp/xoay/thu hồi key, key mới chỉ hiện
  một lần).
- Thoát phase: e2e chứng minh sửa một field `hot` trên UI tới mọi agent ≤ 1 heartbeat; key bị thu hồi bị từ chối ở cả
  hai Gateway ≤ 5 s; xóa sạch Config_Store thì hệ thống quay về hành vi env/file; biến thể hỏng trong tenancy e2e cho
  key và tenant; review bảo mật.

### Phase E: Điều khiển đội agent (≈ 4–5 tuần)

- E1 (không cần Kubernetes, chạy cả Compose): concurrency nóng, tạm dừng capability, restart mềm; UI tương ứng.
- E2: role `das controller` (leader lease, reconcile loop thuần + adapter Kubernetes), RBAC tối thiểu trong Helm chart,
  pool CRUD, scale có drain trước, rolling restart, hiển thị desired/observed.
- Trạng thái E1a (branch `feat/phase-e1-fleet-control`): backend của E1, spec `.kiro/specs/das-fleet-control/`. Gateway ghi
  trạng thái mong muốn vào Redis; `FleetWatcher` trong Manager/Worker áp dụng concurrency và restart mềm mỗi heartbeat;
  Manager đọc capability đang tạm dừng cùng lệnh đọc registry, Job chờ không bị fail. e2e mới `das-e2e-fleet`.
- Trạng thái E1b (branch `feat/phase-e1b-console`): trang chi tiết agent có mục Controls (concurrency, restart mềm), trang
  Capabilities có Pause/Resume kèm ai/khi nào/lý do, Overview cảnh báo khi có capability đang tạm dừng.
- Trạng thái E2: spec ở Req 6–13 của `.kiro/specs/das-fleet-control/`. Chia thành E2a (controller, chart, API), E2b (trang
  Worker pools), E2c (tạo/xóa pool). Spec thay mục 5.5 ở ba điểm: RBAC giới hạn theo tên object (RBAC
  không lọc theo label), không cần quyền patch pod, rolling restart dùng restart mềm của E1 thay cho annotation.
- Trạng thái E2a (branch `feat/phase-e2a-controller`): `das controller`, API `/v1/admin/pools`, chart `controller.enabled`
  và kịch bản kind. E2b (branch `feat/phase-e2b-pools-page`): trang Worker pools. E2c **không làm**
  (quyết định 2026-12-24): thêm và xóa pool qua Helm, vì quyền tạo Deployment không giới hạn được. Bỏ nút "Tạo pool" ở mục 7.7.
- Thoát phase: kind suite (`tests/integration/k8s/`) có kịch bản scale lên/xuống trong khi Request đang chạy mà không
  Job nào bị mất hay vào DLQ; controller mất leader thì replica khác tiếp quản; controller tắt thì hệ thống vẫn chạy
  bình thường (chỉ không điều khiển được).

### Phase F: Chất lượng và hoàn thiện (≈ 18,5 ngày-người, khoảng 4 tuần)

Ước lượng cũ (≈ 2 tuần) là đoán trước khi có Phase B đến E; phân tích ngày 2027-01-02 (Claude Doc "DAS: kế hoạch Phase F
của Console v2") tính lại thành 8 PR, khoảng 17–19 ngày-người.

- Quyết định 2027-01-02: Neo chọn **bản đầy đủ**, theo cả 5 đề xuất:
  - Q-F1: kết quả eval lưu trong Redis qua Gateway (`das eval-answers --record`, `POST /v1/admin/eval-runs`), có lịch
    sử và xu hướng; không chỉ mở file JSON trong trình duyệt.
  - Q-F2: trang Quality chỉ cho Operator (metric của reviewer không tách theo tenant; eval run là việc vận hành).
  - Q-F3: thêm `@axe-core/playwright` (dev) và `@tanstack/react-virtual` cho console, pin đúng version.
  - Q-F4: nợ của Phase B (lọc `GET /v1/requests` theo capability, worker, lỗi, tức TR-4, và e2e Compose 2 Gateway) để
    riêng, không thuộc Phase F.
  - Q-F5: console nằm trong chart `das`, sau `console.enabled` (mặc định tắt).
- Spec: `.kiro/specs/das-quality/` (requirements, design, tasks). Mỗi bước một PR:
  - F0: spec và cập nhật tài liệu này (mục 1, 4.2, 4.7, 6, 7.1, 8) và `console/README.md`. ≈ 1 ngày.
  - F1: nhãn `capability` cho `das_review_verdicts_total`; `range=7d|30d` cho `GET /v1/admin/metrics` (gọi
    `query_range`, bước 1 ngày) và 6 truy vấn đặt tên trước mới (QL-2). ≈ 2 ngày.
  - F2: eval run trong Redis (`das:evalruns`, `das:evalrun:{id}`, script `eval_run_put.lua`, giữ tối đa 200 run, mỗi
    run tối đa 128 KB), `POST`/`GET /v1/admin/eval-runs` và `/{id}` cho Operator, `das eval-answers --record`,
    `das eval-runs import` cho 19 báo cáo trong `docs/benchmarks/` (QL-1). ≈ 3 ngày.
  - F3: trang Quality, tab Eval runs (danh sách, xu hướng, so hai run đến từng task) và Reviewer stats (biểu đồ theo
    ngày kèm bảng số). ≈ 3 ngày.
  - F4: trang so sánh hai Request (`#/compare?a=&b=`), dựng ở trình duyệt từ hai lần gọi `?detail=true`, ghép Job theo
    capability rồi thứ tự trong plan (CM-8). ≈ 2,5 ngày.
  - F5: a11y WCAG 2.2 AA: axe trong Playwright cho các trang chính ở cả hai chế độ màu, sửa độ tương phản, trạng thái
    không chỉ bằng màu, bảng thay cho biểu đồ, vùng bấm 24 px, focus, phím mũi tên trên Timeline. ≈ 3 ngày.
  - F6: hiệu năng: fixture Request 50 Job và test vẽ dưới 1 s, cuộn ảo Live feed, chặn kích thước bundle Overview trong
    CI. ≈ 2 ngày.
  - F7: console trong Helm chart (Deployment non-root, Service, Ingress tùy chọn, `console.resolver` bắt buộc khi bật),
    kịch bản kind. ≈ 2 ngày.
- F1 và F2 phải trước F3; F4 đến F7 chỉ cần F0. Hai câu hỏi nhỏ trong design của spec: F-D1 (cho Operator xóa một eval
  run, trước F2) và F-D2 (Prometheus của Compose giữ bao lâu; quyết định 2027-01-02: 35 ngày).
- Thoát phase: 19 báo cáo cũ nạp được và so được hai run bất kỳ trên trang Quality; axe không còn lỗi serious hoặc
  critical trên các trang chính; Request detail 50 Job vẽ dưới 1 s trong test; `helm install` với
  `console.enabled=true` chạy được trên kind.
- Ngoài Phase F: TR-4 và e2e 2 Gateway của Phase B (Q-F4); tab Logs với Loki (C8); SSO (Q3); tiếng Việt cho UI (Q6).
- Trạng thái F0 (branch `feat/phase-f0-quality-spec`): spec và cập nhật tài liệu này. Đã merge (#32).
- Trạng thái F1 (branch `feat/phase-f1-metrics-range`): `das_review_verdicts_total` có nhãn `capability` (capability
  định tuyến của Job, `none` khi không có); `GET /v1/admin/metrics` nhận `range=7d|30d` (gọi `query_range`, mỗi ngày
  một điểm); 6 truy vấn đặt tên trước mới (`review_verdicts`, `review_rework_ratio`, `review_fail_ratio`,
  `job_truncations`, `llm_fallbacks`, `llm_retries`); Prometheus của Compose giữ 35 ngày. Đã merge (#33).
- Từ 2027-01-02 Neo để thread tự làm hết Phase F: mỗi bước một PR, tự merge khi CI xanh. F-D1 theo đề xuất (có xóa).
- Trạng thái F2 (branch `feat/phase-f2-eval-runs`): `eval_run_put.lua` (một lần mỗi digest, giữ 200 run, không giải mã
  report) và `eval_run_delete.lua`; `POST`, `GET`, `GET /{id}`, `DELETE /{id}` trên `/v1/admin/eval-runs` cho Operator;
  `das eval-answers --record` (`--record-key`, `--task-set`, `--commit`, `--note`) và `das eval-runs import`; test nạp
  đủ 19 báo cáo trong `docs/benchmarks/`.
- Trạng thái F3 (branch `feat/phase-f3-quality-page`): trang Quality (`#/quality`, chỉ Operator). Tab Eval runs: lọc
  theo task set và mode, biểu đồ điểm trung bình theo run, chọn hai run để so điểm chung, theo kind, token, thời gian và
  từng task (mở ra xem từng check và lý do của Judge, hiện dạng chữ thường), xóa một run sau khi xác nhận. Tab Reviewer
  stats: 7 hoặc 30 ngày trong URL, sáu biểu đồ theo ngày, mỗi biểu đồ có bảng số; thiếu Prometheus thì hiện một lời
  giải thích. Mock gateway đọc hai báo cáo thật `eval-hard`.
- Trạng thái F4 (branch `feat/phase-f4-compare`): trang `#/compare?a=&b=` mở từ nút "Compare with…" của Request detail
  (gõ id hoặc chọn trong 10 request gần nhất). Job ghép theo capability đã sắp xếp rồi thứ tự trong plan; hai Job cuối
  (không Job nào phụ thuộc) ghép với nhau khi mỗi bên có đúng một. Mỗi cặp ghi rõ bằng chữ cái gì khác (trạng thái,
  attempt, thời gian, verdict, rework, LLM call, model, token, chi phí); Job lẻ và Job bị replan thay được liệt kê riêng;
  hai kết quả cuối đặt cạnh nhau dạng chữ thường.
- Trạng thái F5 (branch `feat/phase-f5-a11y`): `@axe-core/playwright` 4.14.1 (pin đúng); `e2e/a11y.spec.ts` chạy axe
  trên các trang chính và trang Compare ở cả hai chế độ màu. Màu nhấn đậm hơn để chữ trắng và chữ màu đạt 4.5:1; huy
  hiệu trạng thái có ký hiệu; mọi biểu đồ có bảng số; vùng bấm 24 px; vòng focus rõ và không bị header che; Timeline
  dùng phím mũi tên. Phần kiểm tra bằng tay ghi trong `console/README.md`.
- Trạng thái F6 (branch `feat/phase-f6-perf`): fixture Request 50 Job (có replan và retry) dùng chung cho mock gateway
  và test component; `e2e/perf.spec.ts` đòi Flow vẽ xong dưới 1 s (trung vị 3 lần tải); Live feed cuộn ảo bằng
  `@tanstack/react-virtual` 3.15.7 (2.000 sự kiện, vài chục hàng trong trang); `scripts/check-bundle.mjs` và
  `bundle-budget.json` chặn JS ban đầu của Overview tăng quá 5 %, chạy trong Console_Job.
- Trạng thái F7 (branch `feat/phase-f7-helm-console`): chart `das` có `console.*` (tắt mặc định): Deployment nginx non-root,
  root file system chỉ đọc, Service, Ingress tùy chọn, probe `GET /`; `console.resolver` bắt buộc khi bật (chart báo
  lỗi nếu thiếu), Gateway gọi bằng tên DNS đầy đủ vì resolver của nginx không dùng search domain. CI render thêm
  `ci/values-console.yaml` qua lint, template và kubeconform; kind build `das-console:local` và kiểm tra console trả
  trang và chuyển `/healthz` tới Gateway.
- Thoát Phase F (2027-01-02): F0 đến F6 đã merge (#32 đến #38), F7 và phần này trong PR cuối. Bằng chứng Req 12:
  19 báo cáo trong `docs/benchmarks/` nạp được (`tests/unit/test_eval_runs.py`) và luồng Playwright so hai báo cáo thật
  `eval-hard` trên trang Quality; axe không còn lỗi serious hay critical trên các trang chính và trang Compare ở cả hai
  chế độ màu (Console_Job); Request 50 Job vẽ Flow dưới 1 s (`e2e/perf.spec.ts`); key tenant admin bị `403` trên mọi
  route eval-runs và các tên metric mới (test qua app Gateway thật với fakeredis). Chạy CI tay 53258769917 trên F7:
  Kind_Job 19 test xanh với `console.enabled=true` (console trả trang và chuyển `/healthz` tới Gateway), E2E_Job 68
  test xanh, Integration xanh. Lần chạy kind trước đó bắt được một lỗi thật (image console không build vì một test
  import fixture ngoài `src/`), đã sửa trong F6 cùng một test chặn. Không có ảnh chụp trước và sau cho a11y vì môi
  trường này không tải được trình duyệt; tỉ lệ tương phản tính từ các biến Sass.

Tổng ước lượng: khoảng 24–27 tuần-người (ban đầu 13–15, tăng vì Q1 và Q2; Phase C sau quyết định Q4 là khoảng 4
tuần, không gồm C8; Phase F sau phân tích ngày 2027-01-02 là khoảng 4 tuần thay vì 2). Thứ tự đề xuất: A → B → D → E →
C → F, vì điều khiển (E) cần audit và Config_Store (D) làm nền, còn C phụ thuộc Phase 8 P2 ổn định. Có thể dừng sau A
hoặc B mà vẫn có giá trị riêng.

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
| Cấu hình trong Redis mâu thuẫn với YAML/Helm (hai nguồn sự thật) | Người sửa file không thấy tác dụng | Thứ tự ưu tiên rõ (env > Redis > file), UI và `das config show` hiện nguồn từng giá trị, `das config export` cho GitOps |
| Một cấu hình sai được áp dụng nóng cho cả fleet | Sự cố toàn hệ thống | Validate bằng schema trước commit, agent validate lại và từ chối version lỗi (giữ version cũ, báo lên registry), rollback một click |
| Redis trở thành nơi chứa key | Lộ Redis là lộ quyền truy cập | Chỉ lưu hash; secret LLM không bao giờ vào Redis; khuyến nghị Redis ACL + TLS |
| Fleet_Controller có quyền Kubernetes | Bị chiếm thì phá cluster | Role riêng, RBAC chỉ namespace và label DAS, chỉ scale/patch Deployment và ScaledObject; Gateway không có quyền này |
| Scale xuống giết worker đang chạy Job | Job retry, tốn tiền, có thể vào DLQ | Drain trước, pod-deletion-cost, timeout rồi mới giảm; Job vẫn an toàn nhờ at-least-once hiện có |
| UI đổi replicas trong khi KEDA cũng đổi | Hai bộ điều khiển giành nhau | Pool có KEDA thì UI chỉ chỉnh min/max, không chỉnh replicas |
| Đồ thị lớn khó đọc | UX kém | Gộp node theo wave, thu gọn Job đã xong, mini-map |
| Phase 8 (P2/P3) còn thay đổi mô hình collaboration | UI phải sửa lại | Làm Phase C sau khi P2 ổn định; UI dựa trên event/field có version |

## 11. Câu hỏi mở cho Neo

1. ~~Q1. Phạm vi "quản lý agent"~~ **Đã quyết (2026-12-09): có điều khiển.** Thiết kế ở mục 5.5, Phase E.
2. ~~Q2. Nguồn sự thật cho tenant, key, cấu hình~~ **Đã quyết (2026-12-09): chuyển sang Redis.** Thiết kế ở mục 5.4,
   Phase D.
3. **Q3. Đăng nhập**: API key là đủ, hay cần SSO (Google/GitHub/OIDC công ty)?
4. ~~Q4. Logs: chấp nhận thêm Loki vào observability stack không?~~ **Đã quyết (2027-01-01): chưa thêm Loki.** Phase C
   dựng từ dữ liệu có cấu trúc trong Redis và liên kết Jaeger; tab Logs là bước tùy chọn C8 (mục 5.3, Phase C).
5. **Q5. Người dùng chính**: chủ yếu là bạn (debug collaboration) hay sẽ có team vận hành/khách hàng tenant? Câu trả lời
   đổi thứ tự ưu tiên giữa Phase B (vận hành) và Phase C (debug).
6. **Q6. Ngôn ngữ UI**: giữ tiếng Anh như hiện tại, hay thêm tiếng Việt (i18n)?
7. **Q7. Thứ tự với Phase 8**: làm Phase A song song với P2/P3 của Phase 8, hay đợi Phase 8 ổn định?
8. **Q8. Orchestrator cần hỗ trợ khi scale**: chỉ Kubernetes (Helm chart hiện có), hay cả Docker Compose? Đề xuất: scale
   chỉ trên Kubernetes; Compose có concurrency, pause, restart mềm nhưng không scale (Docker socket = root trên host).
   **Đã quyết 2026-12-24: chỉ Kubernetes.**
9. **Q9. Tenant admin tự quản lý key và settings của tenant mình**, hay chỉ operator mới được sửa? Đề xuất: tenant
   admin tạo/thu hồi key trong tenant mình (không vượt scope của chính họ); settings (quota, budget) chỉ operator sửa.
10. **Q10. Thứ tự ưu tiên env > Redis > file** có ổn không? Phương án khác là Redis > env, khi đó env không còn là lối
    thoát khẩn cấp.
11. **Q11. Lưu bao nhiêu version cấu hình** (đề xuất 100 mỗi scope) và audit giữ bao lâu (đề xuất 90 ngày)?
