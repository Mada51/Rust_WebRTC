use crate::models::{
    ConsultationRoom, CounselorAccount, CounselorLiveView, CounselorStatus, InviteLink,
    ServerWsMessage, WaitingCustomer,
};
use crate::state::{AppState, CounselorRuntime};
use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

#[derive(Debug, Deserialize)]
pub struct AdminLoginRequest {
    pub username: String,
    pub password: String,
}

#[derive(Debug, Serialize)]
pub struct AdminOverviewResponse {
    pub total_counselors: usize,
    pub online_counselors: usize,
    pub available_counselors: usize,
    pub busy_counselors: usize,
    pub waiting_queue_count: usize,
    pub counselors: Vec<CounselorLiveView>,
    pub active_rooms: Vec<ConsultationRoom>,
    pub waiting_queue: Vec<WaitingCustomer>,
    pub invites: Vec<InviteLink>,
    pub room_history: Vec<ConsultationRoom>,
}

#[derive(Debug, Deserialize)]
pub struct CreateCounselorRequest {
    pub username: String,
    pub password: String,
    pub name: String,
    pub department: Option<String>,
    pub email: Option<String>,
    pub specialty: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct CounselorLoginRequest {
    pub username: String,
    pub password: String,
}

#[derive(Debug, Deserialize)]
pub struct CreateInviteRequest {
    pub customer_name_hint: Option<String>,
    pub topic: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct TokenQuery {
    pub token: Option<String>,
}

fn extract_token(headers: &HeaderMap, query_token: Option<String>) -> Option<String> {
    if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
        if let Some(stripped) = auth.strip_prefix("Bearer ") {
            return Some(stripped.trim().to_string());
        }
    }
    query_token
}

/// 관리자 로그인 (`admin` / `admin1234`)
pub async fn admin_login(
    State(state): State<AppState>,
    Json(req): Json<AdminLoginRequest>,
) -> impl IntoResponse {
    if req.username.trim() == "admin" && req.password == "admin1234" {
        let token = format!("adm-{}", Uuid::new_v4());
        let mut inner = state.inner.write().await;
        inner.admin_tokens.insert(token.clone(), Utc::now());
        (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "token": token,
                "admin": {
                    "username": "admin",
                    "name": "시스템 총괄 관리자"
                }
            })),
        )
    } else {
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "ok": false,
                "message": "관리자 아이디 또는 비밀번호가 일치하지 않습니다. (기본 계정: admin / admin1234)"
            })),
        )
    }
}

/// 관리자 대시보드 전체 현황 조회
pub async fn admin_overview(State(state): State<AppState>) -> impl IntoResponse {
    let inner = state.inner.read().await;
    let counselors = inner.list_counselor_views();
    let (online_counselors, available_counselors, busy_counselors, waiting_queue_count) =
        inner.system_metrics();

    let mut active_rooms: Vec<ConsultationRoom> = inner
        .active_rooms
        .values()
        .map(|r| r.room.clone())
        .collect();
    active_rooms.sort_by(|a, b| b.created_at.cmp(&a.created_at));

    let waiting_queue: Vec<WaitingCustomer> = inner
        .waiting_queue
        .iter()
        .map(|q| q.info.clone())
        .collect();

    let mut invites: Vec<InviteLink> = inner.invites.values().cloned().collect();
    invites.sort_by(|a, b| b.created_at.cmp(&a.created_at));

    let resp = AdminOverviewResponse {
        total_counselors: counselors.len(),
        online_counselors,
        available_counselors,
        busy_counselors,
        waiting_queue_count,
        counselors,
        active_rooms,
        waiting_queue,
        invites,
        room_history: inner.room_history.clone(),
    };

    (StatusCode::OK, Json(resp))
}

/// 관리자 페이지에서 신규 상담사 계정 생성
pub async fn admin_create_counselor(
    State(state): State<AppState>,
    Json(req): Json<CreateCounselorRequest>,
) -> impl IntoResponse {
    let username = req.username.trim().to_string();
    let password = req.password.trim().to_string();
    let name = req.name.trim().to_string();

    if username.is_empty() || password.is_empty() || name.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "message": "상담사 아이디, 비밀번호, 성명은 필수 입력 항목입니다."
            })),
        );
    }

    let mut inner = state.inner.write().await;
    let exists = inner
        .counselors
        .values()
        .any(|c| c.account.username.eq_ignore_ascii_case(&username));

    if exists {
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "ok": false,
                "message": format!("이미 존재하는 상담사 아이디('{}')입니다.", username)
            })),
        );
    }

    let now = Utc::now();
    let id = format!("cns-{}", &Uuid::new_v4().to_string()[..8]);
    let auth_key = format!(
        "KEY-{}-{}",
        username.to_uppercase(),
        &Uuid::new_v4().to_string()[..6].to_uppercase()
    );
    let account = CounselorAccount {
        id: id.clone(),
        username,
        password,
        auth_key,
        name,
        department: req
            .department
            .unwrap_or_else(|| "고객상담 본부".to_string())
            .trim()
            .to_string(),
        email: req
            .email
            .unwrap_or_else(|| "counselor@teleconsult.kr".to_string())
            .trim()
            .to_string(),
        specialty: req
            .specialty
            .unwrap_or_else(|| "종합 화상상담".to_string())
            .trim()
            .to_string(),
        created_at: now,
    };

    inner.counselors.insert(
        id.clone(),
        CounselorRuntime {
            account,
            status: CounselorStatus::Offline,
            current_room_id: None,
            last_available_at: now,
            ws_tx: None,
            active_conn_id: None,
        },
    );

    let view = inner.build_counselor_view(&id);
    drop(inner);

    state.save_store().await;

    (
        StatusCode::CREATED,
        Json(json!({
            "ok": true,
            "message": "상담사 계정이 성공적으로 생성되었습니다.",
            "counselor": view
        })),
    )
}

/// 관리자 페이지에서 상담사 계정 삭제
pub async fn admin_delete_counselor(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let mut inner = state.inner.write().await;

    let Some(c_rt) = inner.counselors.get(&id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({
                "ok": false,
                "message": "해당 상담사 계정을 찾을 수 없습니다."
            })),
        );
    };

    if c_rt.current_room_id.is_some() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "message": "현재 상담 진행 중인 상담사 계정은 상담 종료 후 삭제할 수 있습니다."
            })),
        );
    }

    inner.counselors.remove(&id);
    inner.invites.retain(|_, inv| inv.counselor_id != id);
    inner.counselor_tokens.retain(|_, cid| cid != &id);
    inner.broadcast_metrics();
    drop(inner);

    state.save_store().await;

    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "message": "상담사 계정이 삭제되었습니다."
        })),
    )
}

/// 상담사 로그인 API (비밀번호 또는 상담사 인증키 auth_key 모두 허용)
pub async fn counselor_login(
    State(state): State<AppState>,
    Json(req): Json<CounselorLoginRequest>,
) -> impl IntoResponse {
    let username = req.username.trim();
    let credential = req.password.trim();
    let mut inner = state.inner.write().await;

    let found_id = inner
        .counselors
        .values()
        .find(|c| {
            c.account.username.eq_ignore_ascii_case(username)
                && (c.account.password == credential
                    || c.account.auth_key.eq_ignore_ascii_case(credential))
        })
        .map(|c| c.account.id.clone());

    let Some(counselor_id) = found_id else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "ok": false,
                "message": "상담사 아이디 또는 비밀번호(인증키)가 올바르지 않습니다."
            })),
        );
    };

    let token = format!("cns-tok-{}", Uuid::new_v4());
    inner
        .counselor_tokens
        .insert(token.clone(), counselor_id.clone());

    let view = inner.build_counselor_view(&counselor_id);
    let invites = inner.list_counselor_invites(&counselor_id);

    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "token": token,
            "counselor": view,
            "invites": invites
        })),
    )
}

/// 상담사 본인 정보 및 초대 목록 조회
pub async fn counselor_me(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<TokenQuery>,
) -> impl IntoResponse {
    let Some(token) = extract_token(&headers, q.token) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "ok": false, "message": "인증 토큰이 필요합니다." })),
        );
    };

    let inner = state.inner.read().await;
    let Some(counselor_id) = inner.counselor_tokens.get(&token).cloned() else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "ok": false, "message": "유효하지 않거나 만료된 상담사 세션입니다." })),
        );
    };

    let Some(view) = inner.build_counselor_view(&counselor_id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "message": "상담사 계정을 찾을 수 없습니다." })),
        );
    };

    let invites = inner.list_counselor_invites(&counselor_id);
    let active_room = view
        .current_room_id
        .as_ref()
        .and_then(|rid| inner.active_rooms.get(rid))
        .map(|r| r.room.clone());

    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "counselor": view,
            "invites": invites,
            "active_room": active_room
        })),
    )
}

/// 상담사가 고객 초대 URL 생성
pub async fn counselor_create_invite(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<TokenQuery>,
    Json(req): Json<CreateInviteRequest>,
) -> impl IntoResponse {
    let Some(token) = extract_token(&headers, q.token) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "ok": false, "message": "인증 토큰이 필요합니다." })),
        );
    };

    let mut inner = state.inner.write().await;
    let Some(counselor_id) = inner.counselor_tokens.get(&token).cloned() else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "ok": false, "message": "유효하지 않은 상담사 토큰입니다." })),
        );
    };

    let Some(c_rt) = inner.counselors.get(&counselor_id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "message": "상담사 계정이 존재하지 않습니다." })),
        );
    };

    let code = format!("INV-{}", &Uuid::new_v4().to_string()[..6].to_uppercase());
    let customer_name_hint = req
        .customer_name_hint
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let topic = req
        .topic
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "전담 상담사 1:1 초청 화상상담".to_string());

    let invite = InviteLink {
        code: code.clone(),
        counselor_id: counselor_id.clone(),
        counselor_name: c_rt.account.name.clone(),
        department: c_rt.account.department.clone(),
        customer_name_hint,
        topic,
        created_at: Utc::now(),
        is_used: false,
        active_room_id: None,
    };

    inner.invites.insert(code.clone(), invite.clone());
    let invites = inner.list_counselor_invites(&counselor_id);

    if let Some(c_rt) = inner.counselors.get(&counselor_id) {
        if let Some(tx) = &c_rt.ws_tx {
            let _ = tx.send(ServerWsMessage::InvitesUpdated {
                invites: invites.clone(),
            });
        }
    }

    (
        StatusCode::CREATED,
        Json(json!({
            "ok": true,
            "invite": invite,
            "invite_path": format!("/invite/{}", code),
            "invites": invites
        })),
    )
}

/// 상담사가 생성한 초대 URL 삭제
pub async fn counselor_delete_invite(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<TokenQuery>,
    Path(code): Path<String>,
) -> impl IntoResponse {
    let Some(token) = extract_token(&headers, q.token) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "ok": false, "message": "인증 토큰이 필요합니다." })),
        );
    };

    let mut inner = state.inner.write().await;
    let Some(counselor_id) = inner.counselor_tokens.get(&token).cloned() else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "ok": false, "message": "유효하지 않은 상담사 토큰입니다." })),
        );
    };

    inner.invites.remove(&code);
    let invites = inner.list_counselor_invites(&counselor_id);

    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "invites": invites
        })),
    )
}

/// 대표 접속 URL (`/consult`) 및 공개 상태 확인용 API
/// 현재 로그인 중이고 상담 중이 아닌(`Available`) 상담사 수와 목록, 계정 인증키 정보를 반환
pub async fn public_status(State(state): State<AppState>) -> impl IntoResponse {
    let inner = state.inner.read().await;
    let views = inner.list_counselor_views();
    let (online_counselors, available_counselors, busy_counselors, waiting_queue_count) =
        inner.system_metrics();

    let available_list: Vec<serde_json::Value> = views
        .iter()
        .filter(|c| c.status == CounselorStatus::Available && c.is_online && !c.is_in_call)
        .map(|c| {
            json!({
                "id": c.id,
                "name": c.name,
                "department": c.department,
                "specialty": c.specialty,
            })
        })
        .collect();

    let demo_accounts: Vec<serde_json::Value> = views
        .iter()
        .map(|c| {
            json!({
                "id": c.id,
                "username": c.username,
                "password": c.password,
                "auth_key": c.auth_key,
                "active_session_token": c.active_session_token,
                "active_invite_codes": c.active_invite_codes,
                "name": c.name,
                "department": c.department,
                "status": c.status,
                "status_label": c.status_label,
                "is_online": c.is_online,
                "is_in_call": c.is_in_call,
            })
        })
        .collect();

    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "admin_auth": {
                "username": "admin",
                "password": "admin1234",
                "master_auth_key": "ADMIN-MASTER-KEY-2026"
            },
            "total_counselors": views.len(),
            "online_counselors": online_counselors,
            "available_counselors": available_counselors,
            "busy_counselors": busy_counselors,
            "waiting_queue_count": waiting_queue_count,
            "available_counselor_list": available_list,
            "counselor_directory": demo_accounts
        })),
    )
}

/// 고객이 초대 URL(`/invite/{code}`) 접속 시 초대 코드 유효성 및 담당 상담사 상태 조회
pub async fn public_invite_info(
    State(state): State<AppState>,
    Path(code): Path<String>,
) -> impl IntoResponse {
    let inner = state.inner.read().await;
    let normalized = code.trim().to_uppercase();

    let Some(invite) = inner.invites.get(&normalized).cloned() else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({
                "ok": false,
                "message": "유효하지 않거나 만료된 초대 URL 코드입니다."
            })),
        );
    };

    let counselor = inner.build_counselor_view(&invite.counselor_id);

    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "invite": invite,
            "counselor": counselor
        })),
    )
}
