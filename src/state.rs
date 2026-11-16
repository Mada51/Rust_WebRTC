use crate::models::{
    ChatMessage, ConsultationEntryType, ConsultationRoom, CounselorAccount, CounselorLiveView,
    CounselorStatus, InviteLink, PersistentStore, RoomStatus, ServerWsMessage, WaitingCustomer,
};
use chrono::{DateTime, Utc};
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use uuid::Uuid;

pub type WsSender = mpsc::UnboundedSender<ServerWsMessage>;

/// 상담사 실시간 세션 정보
pub struct CounselorRuntime {
    pub account: CounselorAccount,
    pub status: CounselorStatus,
    pub current_room_id: Option<String>,
    pub last_available_at: DateTime<Utc>,
    pub ws_tx: Option<WsSender>,
    pub active_conn_id: Option<String>,
}

/// 대기열에 있는 고객의 실시간 세션
pub struct QueuedCustomerSession {
    pub info: WaitingCustomer,
    pub ws_tx: WsSender,
}

/// 활성 상담방 런타임 채널
pub struct ActiveRoomRuntime {
    pub room: ConsultationRoom,
    pub counselor_tx: Option<WsSender>,
    pub customer_tx: Option<WsSender>,
}

pub struct InnerState {
    pub store_path: PathBuf,
    pub admin_tokens: HashMap<String, DateTime<Utc>>,
    pub counselor_tokens: HashMap<String, String>, // token -> counselor_id
    pub counselors: HashMap<String, CounselorRuntime>, // counselor_id -> runtime
    pub invites: HashMap<String, InviteLink>,      // invite_code -> InviteLink
    pub active_rooms: HashMap<String, ActiveRoomRuntime>, // room_id -> ActiveRoomRuntime
    pub room_history: Vec<ConsultationRoom>,
    pub waiting_queue: VecDeque<QueuedCustomerSession>,
}

#[derive(Clone)]
pub struct AppState {
    pub inner: Arc<RwLock<InnerState>>,
}

impl AppState {
    pub fn new(store_path: PathBuf) -> Self {
        let persistent = Self::load_or_seed(&store_path);
        let mut counselors = HashMap::new();
        let now = Utc::now();

        for mut acc in persistent.counselors {
            if acc.auth_key.is_empty() {
                acc.auth_key = format!(
                    "KEY-{}-{}",
                    acc.username.to_uppercase(),
                    &acc.id.replace("cns-", "").to_uppercase()
                );
            }
            counselors.insert(
                acc.id.clone(),
                CounselorRuntime {
                    account: acc,
                    status: CounselorStatus::Offline,
                    current_room_id: None,
                    last_available_at: now,
                    ws_tx: None,
                    active_conn_id: None,
                },
            );
        }

        let inner = InnerState {
            store_path,
            admin_tokens: HashMap::new(),
            counselor_tokens: HashMap::new(),
            counselors,
            invites: HashMap::new(),
            active_rooms: HashMap::new(),
            room_history: persistent.room_history,
            waiting_queue: VecDeque::new(),
        };

        Self {
            inner: Arc::new(RwLock::new(inner)),
        }
    }

    fn load_or_seed(path: &PathBuf) -> PersistentStore {
        if let Ok(content) = std::fs::read_to_string(path) {
            if let Ok(parsed) = serde_json::from_str::<PersistentStore>(&content) {
                if !parsed.counselors.is_empty() {
                    return parsed;
                }
            }
        }

        let now = Utc::now();
        let default_counselors = vec![
            CounselorAccount {
                id: "cns-001".to_string(),
                username: "cs01".to_string(),
                password: "1234".to_string(),
                auth_key: "KEY-CS01-7F9A2B".to_string(),
                name: "김지훈".to_string(),
                department: "VIP 금융/계약 상담팀".to_string(),
                email: "jihun.kim@teleconsult.kr".to_string(),
                specialty: "신규 계좌개설 · 비대면 본인확인".to_string(),
                created_at: now,
            },
            CounselorAccount {
                id: "cns-002".to_string(),
                username: "cs02".to_string(),
                password: "1234".to_string(),
                auth_key: "KEY-CS02-4C8D1E".to_string(),
                name: "이서연".to_string(),
                department: "고객케어 종합상담팀".to_string(),
                email: "seoyeon.lee@teleconsult.kr".to_string(),
                specialty: "일반 문의 · 서비스 변경/해지".to_string(),
                created_at: now,
            },
            CounselorAccount {
                id: "cns-003".to_string(),
                username: "cs03".to_string(),
                password: "1234".to_string(),
                auth_key: "KEY-CS03-9E3B5A".to_string(),
                name: "박민수".to_string(),
                department: "기술지원 전문상담팀".to_string(),
                email: "minsu.park@teleconsult.kr".to_string(),
                specialty: "장애 진단 · 원격 화면 가이드".to_string(),
                created_at: now,
            },
        ];

        let store = PersistentStore {
            counselors: default_counselors,
            room_history: Vec::new(),
        };

        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if let Ok(serialized) = serde_json::to_string_pretty(&store) {
            let _ = std::fs::write(path, serialized);
        }

        store
    }

    pub async fn save_store(&self) {
        let inner = self.inner.read().await;
        let mut counselors: Vec<CounselorAccount> = inner
            .counselors
            .values()
            .map(|c| c.account.clone())
            .collect();
        counselors.sort_by(|a, b| a.created_at.cmp(&b.created_at));

        let store = PersistentStore {
            counselors,
            room_history: inner.room_history.clone(),
        };
        let path = inner.store_path.clone();
        drop(inner);

        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if let Ok(serialized) = serde_json::to_string_pretty(&store) {
            let _ = std::fs::write(path, serialized);
        }
    }
}

impl InnerState {
    pub fn build_counselor_view(&self, counselor_id: &str) -> Option<CounselorLiveView> {
        let rt = self.counselors.get(counselor_id)?;
        let is_online = rt.ws_tx.is_some() && rt.status != CounselorStatus::Offline;
        let is_in_call = rt.status == CounselorStatus::Busy && rt.current_room_id.is_some();

        let current_customer_name = rt
            .current_room_id
            .as_ref()
            .and_then(|rid| self.active_rooms.get(rid))
            .map(|r| r.room.customer_name.clone());

        let completed_calls_count = self
            .room_history
            .iter()
            .filter(|r| r.counselor_id == counselor_id)
            .count();

        let active_session_token = self
            .counselor_tokens
            .iter()
            .find(|(_, cid)| *cid == counselor_id)
            .map(|(tok, _)| tok.clone());

        let active_invite_codes: Vec<String> = self
            .invites
            .values()
            .filter(|inv| inv.counselor_id == counselor_id)
            .map(|inv| inv.code.clone())
            .collect();

        Some(CounselorLiveView {
            id: rt.account.id.clone(),
            username: rt.account.username.clone(),
            password: rt.account.password.clone(),
            auth_key: rt.account.auth_key.clone(),
            active_session_token,
            active_invite_codes,
            name: rt.account.name.clone(),
            department: rt.account.department.clone(),
            email: rt.account.email.clone(),
            specialty: rt.account.specialty.clone(),
            created_at: rt.account.created_at,
            status: rt.status,
            status_label: rt.status.label_ko().to_string(),
            is_online,
            is_in_call,
            current_room_id: rt.current_room_id.clone(),
            current_customer_name,
            completed_calls_count,
        })
    }

    pub fn list_counselor_views(&self) -> Vec<CounselorLiveView> {
        let mut views: Vec<CounselorLiveView> = self
            .counselors
            .keys()
            .filter_map(|id| self.build_counselor_view(id))
            .collect();
        views.sort_by(|a, b| a.username.cmp(&b.username));
        views
    }

    pub fn list_counselor_invites(&self, counselor_id: &str) -> Vec<InviteLink> {
        let mut list: Vec<InviteLink> = self
            .invites
            .values()
            .filter(|inv| inv.counselor_id == counselor_id)
            .cloned()
            .collect();
        list.sort_by(|a, b| b.created_at.cmp(&a.created_at));
        list
    }

    pub fn system_metrics(&self) -> (usize, usize, usize, usize) {
        let mut online = 0;
        let mut available = 0;
        let mut busy = 0;
        for c in self.counselors.values() {
            if c.ws_tx.is_some() && c.status != CounselorStatus::Offline {
                online += 1;
                if c.status == CounselorStatus::Available && c.current_room_id.is_none() {
                    available += 1;
                } else if c.status == CounselorStatus::Busy {
                    busy += 1;
                }
            }
        }
        (online, available, busy, self.waiting_queue.len())
    }

    pub fn broadcast_metrics(&self) {
        let (online_counselors, available_counselors, busy_counselors, waiting_queue_count) =
            self.system_metrics();
        let msg = ServerWsMessage::SystemMetrics {
            online_counselors,
            available_counselors,
            busy_counselors,
            waiting_queue_count,
        };
        for c in self.counselors.values() {
            if let Some(tx) = &c.ws_tx {
                let _ = tx.send(msg.clone());
            }
        }
        for (idx, q) in self.waiting_queue.iter().enumerate() {
            let _ = q.ws_tx.send(ServerWsMessage::CustomerQueued {
                position: idx + 1,
                online_counselors,
                busy_counselors,
                message: if online_counselors == 0 {
                    "현재 로그인 중인 상담사가 없습니다. 상담사가 로그인하면 즉시 자동 연결됩니다.".to_string()
                } else {
                    format!(
                        "현재 로그인한 상담사({}명)가 모두 상담 중입니다. 상담 종료 즉시 순서대로 연결됩니다. (대기 순번: {}번)",
                        online_counselors,
                        idx + 1
                    )
                },
            });
        }
    }

    /// 로그인 중이고 상담 중이 아닌(`Available`) 상담사 탐색 (가장 오래 대기한 상담사 우선 배정)
    pub fn find_available_counselor(&self) -> Option<String> {
        self.counselors
            .values()
            .filter(|c| {
                c.ws_tx.is_some()
                    && c.status == CounselorStatus::Available
                    && c.current_room_id.is_none()
            })
            .min_by_key(|c| c.last_available_at)
            .map(|c| c.account.id.clone())
    }

    /// 상담사와 고객을 새로운 ConsultationRoom으로 매칭 및 양측 WebSocket 알림 발송
    pub fn create_and_start_room(
        &mut self,
        counselor_id: &str,
        customer_id: String,
        customer_name: String,
        customer_phone: Option<String>,
        topic: String,
        entry_type: ConsultationEntryType,
        invite_code: Option<String>,
        customer_tx: WsSender,
    ) -> Result<ConsultationRoom, String> {
        let counselor_rt = self
            .counselors
            .get_mut(counselor_id)
            .ok_or_else(|| "상담사 정보를 찾을 수 없습니다.".to_string())?;

        let counselor_tx = counselor_rt
            .ws_tx
            .clone()
            .ok_or_else(|| "상담사가 현재 온라인 상태가 아닙니다.".to_string())?;

        let room_id = format!("ROOM-{}", &Uuid::new_v4().to_string()[..8].to_uppercase());
        let now = Utc::now();

        let welcome_chat = ChatMessage {
            id: Uuid::new_v4().to_string(),
            sender_role: "system".to_string(),
            sender_name: "시스템".to_string(),
            message: format!(
                "{} 상담사와 {} 고객님의 화상 상담 세션({})이 시작되었습니다.",
                counselor_rt.account.name,
                customer_name,
                entry_type.label_ko()
            ),
            timestamp: now,
        };

        let room = ConsultationRoom {
            room_id: room_id.clone(),
            counselor_id: counselor_rt.account.id.clone(),
            counselor_name: counselor_rt.account.name.clone(),
            department: counselor_rt.account.department.clone(),
            customer_id,
            customer_name,
            customer_phone,
            topic,
            entry_type,
            entry_type_label: entry_type.label_ko().to_string(),
            invite_code: invite_code.clone(),
            status: RoomStatus::Connecting,
            created_at: now,
            ended_at: None,
            notes: String::new(),
            chat_history: vec![welcome_chat],
        };

        // 상담사 상태를 Busy(상담중)로 즉시 전환하여 중복 배정 방지
        counselor_rt.status = CounselorStatus::Busy;
        counselor_rt.current_room_id = Some(room_id.clone());

        if let Some(code) = &invite_code {
            if let Some(inv) = self.invites.get_mut(code) {
                inv.is_used = true;
                inv.active_room_id = Some(room_id.clone());
            }
        }

        self.active_rooms.insert(
            room_id.clone(),
            ActiveRoomRuntime {
                room: room.clone(),
                counselor_tx: Some(counselor_tx.clone()),
                customer_tx: Some(customer_tx.clone()),
            },
        );

        let counselor_view = self
            .build_counselor_view(counselor_id)
            .expect("counselor view exists");

        // 상담사에게 상담 배정 알림 (상담사가 WebRTC Offer initiator 역할 수행)
        let _ = counselor_tx.send(ServerWsMessage::CallAssigned {
            room: room.clone(),
            initiator: true,
        });

        // 초대 목록 갱신 전송
        if invite_code.is_some() {
            let invites = self.list_counselor_invites(counselor_id);
            let _ = counselor_tx.send(ServerWsMessage::InvitesUpdated { invites });
        }

        // 고객에게 상담사 매칭 완료 알림
        let _ = customer_tx.send(ServerWsMessage::CustomerMatched {
            room: room.clone(),
            counselor: counselor_view,
            initiator: false,
        });

        // 양측이 모두 연결되었으므로 즉시 WebRTC 협상 시작 신호 전송
        let _ = counselor_tx.send(ServerWsMessage::PeerReady {
            room_id: room_id.clone(),
            initiator: true,
        });
        let _ = customer_tx.send(ServerWsMessage::PeerReady {
            room_id: room_id.clone(),
            initiator: false,
        });

        self.broadcast_metrics();

        Ok(room)
    }

    /// 대기열에 기다리는 대표 URL 고객이 있고, 가용 상담사가 생기면 즉시 자동 연결
    pub fn try_dispatch_waiting_queue(&mut self) {
        while !self.waiting_queue.is_empty() {
            let Some(counselor_id) = self.find_available_counselor() else {
                break;
            };

            let Some(queued) = self.waiting_queue.pop_front() else {
                break;
            };

            // 고객의 WebSocket이 아직 살아있는지 확인
            if queued.ws_tx.is_closed() {
                continue;
            }

            let _ = self.create_and_start_room(
                &counselor_id,
                queued.info.customer_id,
                queued.info.customer_name,
                queued.info.customer_phone,
                queued.info.topic,
                ConsultationEntryType::RepresentativeUrl,
                None,
                queued.ws_tx,
            );
        }
        self.broadcast_metrics();
    }

    /// 상담 종료 처리 및 상담사 상태 복귀
    pub fn end_room(&mut self, room_id: &str, ended_by: &str, reason: &str) -> bool {
        let Some(mut active) = self.active_rooms.remove(room_id) else {
            return false;
        };

        active.room.status = RoomStatus::Ended;
        active.room.ended_at = Some(Utc::now());

        let end_msg = ServerWsMessage::CallEnded {
            room_id: room_id.to_string(),
            ended_by: ended_by.to_string(),
            reason: reason.to_string(),
        };

        if let Some(tx) = &active.counselor_tx {
            let _ = tx.send(end_msg.clone());
        }
        if let Some(tx) = &active.customer_tx {
            let _ = tx.send(end_msg);
        }

        if let Some(code) = &active.room.invite_code {
            if let Some(inv) = self.invites.get_mut(code) {
                inv.active_room_id = None;
            }
        }

        let counselor_id = active.room.counselor_id.clone();
        if let Some(c_rt) = self.counselors.get_mut(&counselor_id) {
            if c_rt.current_room_id.as_deref() == Some(room_id) {
                c_rt.current_room_id = None;
                if c_rt.ws_tx.is_some() {
                    c_rt.status = CounselorStatus::Available;
                    c_rt.last_available_at = Utc::now();
                    if let Some(tx) = &c_rt.ws_tx {
                        let _ = tx.send(ServerWsMessage::StatusUpdated {
                            status: CounselorStatus::Available,
                            status_label: CounselorStatus::Available.label_ko().to_string(),
                        });
                    }
                } else {
                    c_rt.status = CounselorStatus::Offline;
                }
            }
        }

        self.room_history.insert(0, active.room);
        if self.room_history.len() > 100 {
            self.room_history.truncate(100);
        }

        // 상담이 끝난 상담사가 다시 Available 상태가 되었으므로 대기열 고객 자동 배정 시도
        self.try_dispatch_waiting_queue();
        true
    }
}
