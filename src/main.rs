mod handlers;
mod models;
mod state;
mod ws;

use axum::{
    extract::Path,
    response::{Html, IntoResponse},
    routing::{delete, get, post},
    Router,
};
use state::AppState;
use std::net::SocketAddr;
use std::path::PathBuf;
use tower_http::{cors::CorsLayer, services::ServeDir, trace::TraceLayer};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

async fn serve_index() -> impl IntoResponse {
    let html = tokio::fs::read_to_string("static/index.html")
        .await
        .unwrap_or_else(|_| "<h1>index.html not found</h1>".to_string());
    Html(html)
}

async fn serve_admin() -> impl IntoResponse {
    let html = tokio::fs::read_to_string("static/admin.html")
        .await
        .unwrap_or_else(|_| "<h1>admin.html not found</h1>".to_string());
    Html(html)
}

async fn serve_counselor() -> impl IntoResponse {
    let html = tokio::fs::read_to_string("static/counselor.html")
        .await
        .unwrap_or_else(|_| "<h1>counselor.html not found</h1>".to_string());
    Html(html)
}

async fn serve_consult() -> impl IntoResponse {
    let html = tokio::fs::read_to_string("static/consult.html")
        .await
        .unwrap_or_else(|_| "<h1>consult.html not found</h1>".to_string());
    Html(html)
}

async fn serve_invite_page(Path(_code): Path<String>) -> impl IntoResponse {
    let html = tokio::fs::read_to_string("static/consult.html")
        .await
        .unwrap_or_else(|_| "<h1>consult.html not found</h1>".to_string());
    Html(html)
}

#[tokio::main]
async fn main() {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "rust_webrtc_consultation=info,tower_http=info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let store_path = PathBuf::from("data/store.json");
    let state = AppState::new(store_path);

    let app = Router::new()
        // 웹 페이지 라우트
        .route("/", get(serve_index))
        .route("/admin", get(serve_admin))
        .route("/counselor", get(serve_counselor))
        .route("/consult", get(serve_consult))
        .route("/invite/{code}", get(serve_invite_page))
        // 관리자 API
        .route("/api/admin/login", post(handlers::admin_login))
        .route("/api/admin/overview", get(handlers::admin_overview))
        .route(
            "/api/admin/counselors",
            post(handlers::admin_create_counselor),
        )
        .route(
            "/api/admin/counselors/{id}",
            delete(handlers::admin_delete_counselor),
        )
        // 상담사 API
        .route("/api/counselor/login", post(handlers::counselor_login))
        .route("/api/counselor/me", get(handlers::counselor_me))
        .route(
            "/api/counselor/invites",
            post(handlers::counselor_create_invite),
        )
        .route(
            "/api/counselor/invites/{code}",
            delete(handlers::counselor_delete_invite),
        )
        // 고객 및 대표 URL 공개 API
        .route("/api/public/status", get(handlers::public_status))
        .route(
            "/api/public/invites/{code}",
            get(handlers::public_invite_info),
        )
        // WebRTC 시그널링 및 실시간 라우팅 WebSocket
        .route("/ws", get(ws::ws_handler))
        // 정적 리소스
        .nest_service("/static", ServeDir::new("static"))
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(8080);

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    tracing::info!("🚀 Rust WebRTC 화상 상담 솔루션 서버 시작: http://0.0.0.0:{}", port);
    tracing::info!("   - 통합 포털:       http://localhost:{}/", port);
    tracing::info!("   - 관리자 페이지:   http://localhost:{}/admin", port);
    tracing::info!("   - 상담사 페이지:   http://localhost:{}/counselor", port);
    tracing::info!("   - 대표 접속 URL:   http://localhost:{}/consult", port);

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("포트 바인딩에 실패했습니다");

    axum::serve(listener, app)
        .await
        .expect("서버 실행 중 오류가 발생했습니다");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{
        ConsultationEntryType, CounselorAccount, CounselorStatus, ServerWsMessage, WaitingCustomer,
    };
    use crate::state::{CounselorRuntime, QueuedCustomerSession};
    use chrono::Utc;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn test_acd_routing_and_invite_flow() {
        let temp_store = std::env::temp_dir().join(format!("test_store_{}.json", uuid::Uuid::new_v4()));
        let state = AppState::new(temp_store.clone());

        let mut inner = state.inner.write().await;

        // 1. 관리자: 신규 상담사 계정 생성 (cns-test)
        let now = Utc::now();
        inner.counselors.insert(
            "cns-test".to_string(),
            CounselorRuntime {
                account: CounselorAccount {
                    id: "cns-test".to_string(),
                    username: "test_cns".to_string(),
                    password: "1234".to_string(),
                    auth_key: "KEY-TEST-01".to_string(),
                    name: "테스트상담사".to_string(),
                    department: "화상상담팀".to_string(),
                    email: "test@teleconsult.kr".to_string(),
                    specialty: "비대면 상담".to_string(),
                    created_at: now,
                },
                status: CounselorStatus::Offline,
                current_room_id: None,
                last_available_at: now,
                ws_tx: None,
                active_conn_id: None,
            },
        );

        // 아직 아무도 로그인하지 않았으므로 가용 상담사는 없어야 함
        assert_eq!(inner.find_available_counselor(), None);

        // 2. 상담사 1 (cns-001) 로그인 (Available)
        let (c1_tx, mut c1_rx) = mpsc::unbounded_channel::<ServerWsMessage>();
        if let Some(c1) = inner.counselors.get_mut("cns-001") {
            c1.ws_tx = Some(c1_tx);
            c1.status = CounselorStatus::Available;
            c1.last_available_at = Utc::now();
        }

        // 이제 cns-001이 가용 상담사로 조회되어야 함
        assert_eq!(
            inner.find_available_counselor(),
            Some("cns-001".to_string())
        );

        // 3. 상담사 1이 초대한 고객 1 연결 -> cns-001이 Busy(상담중) 상태로 전환됨
        let (cust1_tx, mut _cust1_rx) = mpsc::unbounded_channel::<ServerWsMessage>();
        let room1 = inner
            .create_and_start_room(
                "cns-001",
                "cust-1".to_string(),
                "초대고객".to_string(),
                None,
                "초대 URL 상담".to_string(),
                ConsultationEntryType::DirectInvite,
                Some("INV-TEST01".to_string()),
                cust1_tx,
            )
            .expect("room1 created");

        assert_eq!(
            inner.counselors.get("cns-001").unwrap().status,
            CounselorStatus::Busy
        );
        // cns-001이 상담 중이므로 가용 상담사는 다시 None이어야 함
        assert_eq!(inner.find_available_counselor(), None);

        // 4. 상담사 2 (cns-test) 로그인 -> 로그인 중이고 상담 중이 아닌 상담사는 cns-test 뿐!
        let (c2_tx, mut _c2_rx) = mpsc::unbounded_channel::<ServerWsMessage>();
        if let Some(c2) = inner.counselors.get_mut("cns-test") {
            c2.ws_tx = Some(c2_tx);
            c2.status = CounselorStatus::Available;
            c2.last_available_at = Utc::now();
        }

        // 대표 접속 URL로 고객 2가 접속하면 로그인 중이고 상담 중이 아닌 cns-test가 선택되어야 함!
        let matched_id = inner.find_available_counselor();
        assert_eq!(matched_id, Some("cns-test".to_string()));

        let (cust2_tx, mut _cust2_rx) = mpsc::unbounded_channel::<ServerWsMessage>();
        let room2 = inner
            .create_and_start_room(
                "cns-test",
                "cust-2".to_string(),
                "대표URL고객".to_string(),
                None,
                "대표 URL 상담요청".to_string(),
                ConsultationEntryType::RepresentativeUrl,
                None,
                cust2_tx,
            )
            .expect("room2 created");

        assert_eq!(room2.counselor_id, "cns-test");
        assert_eq!(
            inner.counselors.get("cns-test").unwrap().status,
            CounselorStatus::Busy
        );

        // 5. 모든 로그인 상담사(cns-001, cns-test)가 상담 중일 때 대표 URL로 고객 3이 접속하면 대기열 등록 후
        //    cns-001이 상담을 종료하는 즉시 고객 3이 cns-001에게 자동 배정되어야 함!
        let (cust3_tx, mut cust3_rx) = mpsc::unbounded_channel::<ServerWsMessage>();
        inner.waiting_queue.push_back(QueuedCustomerSession {
            info: WaitingCustomer {
                customer_id: "cust-3".to_string(),
                customer_name: "대기고객".to_string(),
                customer_phone: None,
                topic: "대기 후 자동연결".to_string(),
                requested_at: Utc::now(),
            },
            ws_tx: cust3_tx,
        });

        assert_eq!(inner.waiting_queue.len(), 1);

        // cns-001이 room1 상담을 종료함 -> 자동으로 waiting_queue의 cust-3과 매칭됨!
        inner.end_room(&room1.room_id, "김지훈 상담사", "상담 종료");
        assert_eq!(inner.waiting_queue.len(), 0);
        assert_eq!(
            inner.counselors.get("cns-001").unwrap().status,
            CounselorStatus::Busy
        );

        // cust3_rx가 CustomerMatched 메시지를 수신했는지 확인
        let mut matched_received = false;
        while let Ok(msg) = cust3_rx.try_recv() {
            if let ServerWsMessage::CustomerMatched { counselor, .. } = msg {
                assert_eq!(counselor.id, "cns-001");
                matched_received = true;
            }
        }
        assert!(matched_received);
        assert!(c1_rx.try_recv().is_ok());

        let _ = std::fs::remove_file(temp_store);
    }
}

