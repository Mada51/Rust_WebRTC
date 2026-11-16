use crate::models::{
    ChatMessage, ClientWsMessage, ConsultationEntryType, CounselorStatus, RoomStatus,
    ServerWsMessage, WaitingCustomer,
};
use crate::state::{AppState, QueuedCustomerSession};
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Query, State,
    },
    response::IntoResponse,
};
use chrono::Utc;
use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::mpsc;
use uuid::Uuid;

#[derive(Debug, Deserialize)]
pub struct WsConnectParams {
    /// "counselor" | "customer"
    pub role: String,
    /// 상담사용 인증 토큰
    pub token: Option<String>,
    /// 고객용 접속 모드: "representative" (대표 URL) | "invite" (초대 URL)
    pub mode: Option<String>,
    /// 초대 URL 코드 (mode == "invite" 인 경우)
    pub code: Option<String>,
    /// 고객 성명
    pub name: Option<String>,
    /// 고객 연락처
    pub phone: Option<String>,
    /// 상담 요청 주제/문의 내용
    pub topic: Option<String>,
}

pub async fn ws_handler(
    ws: WebSocketUpgrade,
    Query(params): Query<WsConnectParams>,
    State(state): State<AppState>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, params, state))
}

async fn handle_socket(socket: WebSocket, params: WsConnectParams, state: AppState) {
    if params.role == "counselor" {
        handle_counselor_socket(socket, params, state).await;
    } else {
        handle_customer_socket(socket, params, state).await;
    }
}

async fn handle_counselor_socket(socket: WebSocket, params: WsConnectParams, state: AppState) {
    let (mut ws_sender, mut ws_receiver) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<ServerWsMessage>();

    // 송신 태스크
    let send_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if let Ok(json_text) = serde_json::to_string(&msg) {
                if ws_sender.send(Message::Text(json_text.into())).await.is_err() {
                    break;
                }
            }
        }
    });

    let token = params.token.unwrap_or_default();
    let conn_id = Uuid::new_v4().to_string();

    let counselor_id = {
        let mut inner = state.inner.write().await;
        let Some(cid) = inner.counselor_tokens.get(&token).cloned() else {
            let _ = tx.send(ServerWsMessage::Error {
                code: "AUTH_FAILED".to_string(),
                message: "유효하지 않은 상담사 세션입니다. 다시 로그인해 주세요.".to_string(),
            });
            return;
        };

        let Some(c_rt) = inner.counselors.get_mut(&cid) else {
            let _ = tx.send(ServerWsMessage::Error {
                code: "NOT_FOUND".to_string(),
                message: "상담사 계정을 찾을 수 없습니다.".to_string(),
            });
            return;
        };

        c_rt.ws_tx = Some(tx.clone());
        c_rt.active_conn_id = Some(conn_id.clone());

        if c_rt.current_room_id.is_some() {
            c_rt.status = CounselorStatus::Busy;
        } else {
            c_rt.status = CounselorStatus::Available;
            c_rt.last_available_at = Utc::now();
        }

        // 활성 방이 있다면 상담사 채널 갱신
        if let Some(rid) = c_rt.current_room_id.clone() {
            if let Some(active_room) = inner.active_rooms.get_mut(&rid) {
                active_room.counselor_tx = Some(tx.clone());
            }
        }

        let view = inner.build_counselor_view(&cid).unwrap();
        let invites = inner.list_counselor_invites(&cid);
        let active_room = view
            .current_room_id
            .as_ref()
            .and_then(|rid| inner.active_rooms.get(rid))
            .map(|r| r.room.clone());
        let waiting_queue_count = inner.waiting_queue.len();

        let _ = tx.send(ServerWsMessage::CounselorRegistered {
            counselor: view,
            invites,
            active_room,
            waiting_queue_count,
        });

        // 로그인 직후 가용 상태가 되었으므로 대표 URL 대기열 고객 자동 연결 확인
        inner.try_dispatch_waiting_queue();

        cid
    };

    // 상담사 메시지 수신 루프
    while let Some(Ok(msg)) = ws_receiver.next().await {
        let Message::Text(text) = msg else {
            continue;
        };

        let Ok(client_msg) = serde_json::from_str::<ClientWsMessage>(&text) else {
            continue;
        };

        match client_msg {
            ClientWsMessage::SetStatus { status } => {
                let mut inner = state.inner.write().await;
                if let Some(c_rt) = inner.counselors.get_mut(&counselor_id) {
                    if c_rt.current_room_id.is_some() {
                        let _ = tx.send(ServerWsMessage::Error {
                            code: "BUSY_IN_CALL".to_string(),
                            message: "화상 상담 진행 중에는 상태를 변경할 수 없습니다.".to_string(),
                        });
                        continue;
                    }
                    let next_status = match status {
                        CounselorStatus::Away => CounselorStatus::Away,
                        _ => CounselorStatus::Available,
                    };
                    c_rt.status = next_status;
                    if next_status == CounselorStatus::Available {
                        c_rt.last_available_at = Utc::now();
                    }
                    let _ = tx.send(ServerWsMessage::StatusUpdated {
                        status: next_status,
                        status_label: next_status.label_ko().to_string(),
                    });
                }
                inner.try_dispatch_waiting_queue();
            }
            ClientWsMessage::WebrtcOffer { room_id, sdp } => {
                let inner = state.inner.read().await;
                if let Some(room_rt) = inner.active_rooms.get(&room_id) {
                    if let Some(cust_tx) = &room_rt.customer_tx {
                        let _ = cust_tx.send(ServerWsMessage::WebrtcOffer { room_id, sdp });
                    }
                }
            }
            ClientWsMessage::WebrtcAnswer { room_id, sdp } => {
                let inner = state.inner.read().await;
                if let Some(room_rt) = inner.active_rooms.get(&room_id) {
                    if let Some(cust_tx) = &room_rt.customer_tx {
                        let _ = cust_tx.send(ServerWsMessage::WebrtcAnswer { room_id, sdp });
                    }
                }
            }
            ClientWsMessage::WebrtcIceCandidate { room_id, candidate } => {
                let inner = state.inner.read().await;
                if let Some(room_rt) = inner.active_rooms.get(&room_id) {
                    if let Some(cust_tx) = &room_rt.customer_tx {
                        let _ = cust_tx.send(ServerWsMessage::WebrtcIceCandidate {
                            room_id,
                            candidate,
                        });
                    }
                }
            }
            ClientWsMessage::WebrtcConnected { room_id } => {
                let mut inner = state.inner.write().await;
                if let Some(room_rt) = inner.active_rooms.get_mut(&room_id) {
                    room_rt.room.status = RoomStatus::Active;
                }
            }
            ClientWsMessage::MediaState {
                room_id,
                audio_enabled,
                video_enabled,
                screen_sharing,
            } => {
                let inner = state.inner.read().await;
                if let Some(room_rt) = inner.active_rooms.get(&room_id) {
                    if let Some(cust_tx) = &room_rt.customer_tx {
                        let _ = cust_tx.send(ServerWsMessage::PeerMediaState {
                            room_id,
                            audio_enabled,
                            video_enabled,
                            screen_sharing,
                        });
                    }
                }
            }
            ClientWsMessage::Chat { room_id, message } => {
                let trimmed = message.trim().to_string();
                if trimmed.is_empty() {
                    continue;
                }
                let mut inner = state.inner.write().await;
                let counselor_name = inner
                    .counselors
                    .get(&counselor_id)
                    .map(|c| c.account.name.clone())
                    .unwrap_or_else(|| "상담사".to_string());

                if let Some(room_rt) = inner.active_rooms.get_mut(&room_id) {
                    let chat = ChatMessage {
                        id: Uuid::new_v4().to_string(),
                        sender_role: "counselor".to_string(),
                        sender_name: format!("{} 상담사", counselor_name),
                        message: trimmed,
                        timestamp: Utc::now(),
                    };
                    room_rt.room.chat_history.push(chat.clone());
                    let evt = ServerWsMessage::ChatMessage {
                        room_id: room_id.clone(),
                        chat,
                    };
                    if let Some(c_tx) = &room_rt.counselor_tx {
                        let _ = c_tx.send(evt.clone());
                    }
                    if let Some(u_tx) = &room_rt.customer_tx {
                        let _ = u_tx.send(evt);
                    }
                }
            }
            ClientWsMessage::SaveNotes { room_id, notes } => {
                let mut inner = state.inner.write().await;
                if let Some(room_rt) = inner.active_rooms.get_mut(&room_id) {
                    room_rt.room.notes = notes.clone();
                    if let Some(c_tx) = &room_rt.counselor_tx {
                        let _ = c_tx.send(ServerWsMessage::NotesSaved { room_id, notes });
                    }
                }
            }
            ClientWsMessage::EndCall { room_id, reason } => {
                let mut inner = state.inner.write().await;
                let counselor_name = inner
                    .counselors
                    .get(&counselor_id)
                    .map(|c| format!("{} 상담사", c.account.name))
                    .unwrap_or_else(|| "상담사".to_string());
                let ended = inner.end_room(
                    &room_id,
                    &counselor_name,
                    &reason.unwrap_or_else(|| "상담사가 화상 상담을 종료했습니다.".to_string()),
                );
                drop(inner);
                if ended {
                    state.save_store().await;
                }
            }
            ClientWsMessage::Ping => {
                let _ = tx.send(ServerWsMessage::Pong);
            }
        }
    }

    // 상담사 연결 종료 정리
    let mut should_save = false;
    {
        let mut inner = state.inner.write().await;
        let is_current_conn = inner
            .counselors
            .get(&counselor_id)
            .map(|c| c.active_conn_id.as_deref() == Some(conn_id.as_str()))
            .unwrap_or(false);

        if is_current_conn {
            let room_to_end = inner
                .counselors
                .get(&counselor_id)
                .and_then(|c| c.current_room_id.clone());

            if let Some(c_rt) = inner.counselors.get_mut(&counselor_id) {
                c_rt.ws_tx = None;
                c_rt.active_conn_id = None;
                c_rt.status = CounselorStatus::Offline;
                c_rt.current_room_id = None;
            }

            if let Some(rid) = room_to_end {
                should_save = inner.end_room(
                    &rid,
                    "시스템",
                    "상담사의 네트워크 연결이 종료되어 상담이 마감되었습니다.",
                );
            } else {
                inner.broadcast_metrics();
            }
        }
    }
    if should_save {
        state.save_store().await;
    }

    send_task.abort();
}

async fn handle_customer_socket(socket: WebSocket, params: WsConnectParams, state: AppState) {
    let (mut ws_sender, mut ws_receiver) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<ServerWsMessage>();

    let send_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if let Ok(json_text) = serde_json::to_string(&msg) {
                if ws_sender.send(Message::Text(json_text.into())).await.is_err() {
                    break;
                }
            }
        }
    });

    let customer_id = format!("cust-{}", &Uuid::new_v4().to_string()[..8]);
    let customer_name = params
        .name
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "방문고객".to_string());
    let customer_phone = params
        .phone
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let topic = params
        .topic
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "화상 상담 요청".to_string());
    let mode = params
        .mode
        .unwrap_or_else(|| "representative".to_string());

    // 접속 모드에 따른 라우팅 처리
    {
        let mut inner = state.inner.write().await;

        if mode == "invite" {
            let code = params
                .code
                .unwrap_or_default()
                .trim()
                .to_uppercase();

            let Some(invite) = inner.invites.get(&code).cloned() else {
                let _ = tx.send(ServerWsMessage::Error {
                    code: "INVALID_INVITE".to_string(),
                    message: "유효하지 않거나 삭제된 초대 URL입니다.".to_string(),
                });
                return;
            };

            let Some(c_rt) = inner.counselors.get(&invite.counselor_id) else {
                let _ = tx.send(ServerWsMessage::Error {
                    code: "COUNSELOR_NOT_FOUND".to_string(),
                    message: "초대한 상담사 계정을 찾을 수 없습니다.".to_string(),
                });
                return;
            };

            if c_rt.ws_tx.is_none() || c_rt.status == CounselorStatus::Offline {
                let _ = tx.send(ServerWsMessage::Error {
                    code: "COUNSELOR_OFFLINE".to_string(),
                    message: format!(
                        "초대한 {} 상담사가 현재 로그인 상태가 아닙니다. 상담사가 로그인한 후 다시 접속해 주세요.",
                        invite.counselor_name
                    ),
                });
                return;
            }

            if c_rt.current_room_id.is_some() {
                let _ = tx.send(ServerWsMessage::Error {
                    code: "COUNSELOR_BUSY".to_string(),
                    message: format!(
                        "{} 상담사가 현재 다른 고객과 상담 중입니다. 잠시 후 다시 접속해 주세요.",
                        invite.counselor_name
                    ),
                });
                return;
            }

            let final_name = if customer_name == "방문고객" {
                invite
                    .customer_name_hint
                    .clone()
                    .unwrap_or(customer_name.clone())
            } else {
                customer_name.clone()
            };

            let final_topic = if topic == "화상 상담 요청" {
                invite.topic.clone()
            } else {
                topic.clone()
            };

            if let Err(err_msg) = inner.create_and_start_room(
                &invite.counselor_id,
                customer_id.clone(),
                final_name,
                customer_phone,
                final_topic,
                ConsultationEntryType::DirectInvite,
                Some(code),
                tx.clone(),
            ) {
                let _ = tx.send(ServerWsMessage::Error {
                    code: "MATCH_ERROR".to_string(),
                    message: err_msg,
                });
                return;
            }
        } else {
            // 대표 접속 URL ("representative") 모드:
            // 현재 로그인 중이고 상담을 하고 있지 않은(Available) 상담사를 찾아 즉시 연결!
            if let Some(available_counselor_id) = inner.find_available_counselor() {
                if let Err(err_msg) = inner.create_and_start_room(
                    &available_counselor_id,
                    customer_id.clone(),
                    customer_name.clone(),
                    customer_phone,
                    topic.clone(),
                    ConsultationEntryType::RepresentativeUrl,
                    None,
                    tx.clone(),
                ) {
                    let _ = tx.send(ServerWsMessage::Error {
                        code: "MATCH_ERROR".to_string(),
                        message: err_msg,
                    });
                    return;
                }
            } else {
                // 현재 가용 상담사가 없는 경우 (모두 상담 중이거나 오프라인):
                // 대기열에 등록하고 가용 상담사가 생기는 즉시 자동 매칭
                inner.waiting_queue.push_back(QueuedCustomerSession {
                    info: WaitingCustomer {
                        customer_id: customer_id.clone(),
                        customer_name: customer_name.clone(),
                        customer_phone,
                        topic: topic.clone(),
                        requested_at: Utc::now(),
                    },
                    ws_tx: tx.clone(),
                });
                inner.broadcast_metrics();
            }
        }
    }

    // 고객 메시지 수신 루프
    while let Some(Ok(msg)) = ws_receiver.next().await {
        let Message::Text(text) = msg else {
            continue;
        };

        let Ok(client_msg) = serde_json::from_str::<ClientWsMessage>(&text) else {
            continue;
        };

        match client_msg {
            ClientWsMessage::WebrtcOffer { room_id, sdp } => {
                let inner = state.inner.read().await;
                if let Some(room_rt) = inner.active_rooms.get(&room_id) {
                    if let Some(c_tx) = &room_rt.counselor_tx {
                        let _ = c_tx.send(ServerWsMessage::WebrtcOffer { room_id, sdp });
                    }
                }
            }
            ClientWsMessage::WebrtcAnswer { room_id, sdp } => {
                let inner = state.inner.read().await;
                if let Some(room_rt) = inner.active_rooms.get(&room_id) {
                    if let Some(c_tx) = &room_rt.counselor_tx {
                        let _ = c_tx.send(ServerWsMessage::WebrtcAnswer { room_id, sdp });
                    }
                }
            }
            ClientWsMessage::WebrtcIceCandidate { room_id, candidate } => {
                let inner = state.inner.read().await;
                if let Some(room_rt) = inner.active_rooms.get(&room_id) {
                    if let Some(c_tx) = &room_rt.counselor_tx {
                        let _ = c_tx.send(ServerWsMessage::WebrtcIceCandidate {
                            room_id,
                            candidate,
                        });
                    }
                }
            }
            ClientWsMessage::WebrtcConnected { room_id } => {
                let mut inner = state.inner.write().await;
                if let Some(room_rt) = inner.active_rooms.get_mut(&room_id) {
                    room_rt.room.status = RoomStatus::Active;
                }
            }
            ClientWsMessage::MediaState {
                room_id,
                audio_enabled,
                video_enabled,
                screen_sharing,
            } => {
                let inner = state.inner.read().await;
                if let Some(room_rt) = inner.active_rooms.get(&room_id) {
                    if let Some(c_tx) = &room_rt.counselor_tx {
                        let _ = c_tx.send(ServerWsMessage::PeerMediaState {
                            room_id,
                            audio_enabled,
                            video_enabled,
                            screen_sharing,
                        });
                    }
                }
            }
            ClientWsMessage::Chat { room_id, message } => {
                let trimmed = message.trim().to_string();
                if trimmed.is_empty() {
                    continue;
                }
                let mut inner = state.inner.write().await;
                if let Some(room_rt) = inner.active_rooms.get_mut(&room_id) {
                    let chat = ChatMessage {
                        id: Uuid::new_v4().to_string(),
                        sender_role: "customer".to_string(),
                        sender_name: format!("{} 고객님", room_rt.room.customer_name),
                        message: trimmed,
                        timestamp: Utc::now(),
                    };
                    room_rt.room.chat_history.push(chat.clone());
                    let evt = ServerWsMessage::ChatMessage {
                        room_id: room_id.clone(),
                        chat,
                    };
                    if let Some(c_tx) = &room_rt.counselor_tx {
                        let _ = c_tx.send(evt.clone());
                    }
                    if let Some(u_tx) = &room_rt.customer_tx {
                        let _ = u_tx.send(evt);
                    }
                }
            }
            ClientWsMessage::EndCall { room_id, reason } => {
                let mut inner = state.inner.write().await;
                let ended = inner.end_room(
                    &room_id,
                    &format!("{} 고객님", customer_name),
                    &reason.unwrap_or_else(|| "고객님이 화상 상담을 종료했습니다.".to_string()),
                );
                drop(inner);
                if ended {
                    state.save_store().await;
                }
            }
            ClientWsMessage::Ping => {
                let _ = tx.send(ServerWsMessage::Pong);
            }
            _ => {}
        }
    }

    // 고객 연결 종료 시 대기열 제거 또는 활성 상담방 종료
    let mut should_save = false;
    {
        let mut inner = state.inner.write().await;
        let before_len = inner.waiting_queue.len();
        inner
            .waiting_queue
            .retain(|q| q.info.customer_id != customer_id);
        let removed_from_queue = inner.waiting_queue.len() != before_len;

        let active_room_id = inner
            .active_rooms
            .values()
            .find(|r| r.room.customer_id == customer_id)
            .map(|r| r.room.room_id.clone());

        if let Some(rid) = active_room_id {
            should_save = inner.end_room(
                &rid,
                &format!("{} 고객님", customer_name),
                "고객님의 브라우저 연결이 종료되어 상담이 마감되었습니다.",
            );
        } else if removed_from_queue {
            inner.broadcast_metrics();
        }
    }
    if should_save {
        state.save_store().await;
    }

    send_task.abort();
}
