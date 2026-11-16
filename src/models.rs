use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// 상담사 실시간 상태
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CounselorStatus {
    /// 로그아웃 또는 WebSocket 미연결 상태
    Offline,
    /// 로그인 중이며 현재 상담 중이 아닌 상태 (대표 URL 상담 연결 가능)
    Available,
    /// 현재 고객과 WebRTC 화상 상담 진행 중인 상태
    Busy,
    /// 로그인 중이나 자리비움 상태
    Away,
}

impl CounselorStatus {
    pub fn label_ko(&self) -> &'static str {
        match self {
            CounselorStatus::Offline => "오프라인",
            CounselorStatus::Available => "상담 대기중 (연결가능)",
            CounselorStatus::Busy => "상담 진행중",
            CounselorStatus::Away => "자리비움",
        }
    }
}

/// 상담사 계정 정보 (관리자 페이지에서 생성)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CounselorAccount {
    pub id: String,
    pub username: String,
    pub password: String,
    #[serde(default)]
    pub auth_key: String,
    pub name: String,
    pub department: String,
    pub email: String,
    pub specialty: String,
    pub created_at: DateTime<Utc>,
}

/// 실시간 상담사 상태 뷰 (API 응답용)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CounselorLiveView {
    pub id: String,
    pub username: String,
    pub password: String,
    pub auth_key: String,
    pub active_session_token: Option<String>,
    pub active_invite_codes: Vec<String>,
    pub name: String,
    pub department: String,
    pub email: String,
    pub specialty: String,
    pub created_at: DateTime<Utc>,
    pub status: CounselorStatus,
    pub status_label: String,
    pub is_online: bool,
    pub is_in_call: bool,
    pub current_room_id: Option<String>,
    pub current_customer_name: Option<String>,
    pub completed_calls_count: usize,
}

/// 상담사가 생성하는 고객 초대 URL 정보
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InviteLink {
    pub code: String,
    pub counselor_id: String,
    pub counselor_name: String,
    pub department: String,
    pub customer_name_hint: Option<String>,
    pub topic: String,
    pub created_at: DateTime<Utc>,
    pub is_used: bool,
    pub active_room_id: Option<String>,
}

/// 상담 인입 경로
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConsultationEntryType {
    /// 상담사가 생성한 초대 URL을 통한 접속
    DirectInvite,
    /// 대표 접속 URL을 통한 접속 (가용 상담사 자동 매칭)
    RepresentativeUrl,
}

impl ConsultationEntryType {
    pub fn label_ko(&self) -> &'static str {
        match self {
            ConsultationEntryType::DirectInvite => "상담사 초대 URL",
            ConsultationEntryType::RepresentativeUrl => "대표 접속 URL (자동배정)",
        }
    }
}

/// 상담 세션 상태
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoomStatus {
    /// 상담사 연결 및 WebRTC 협상 진행중
    Connecting,
    /// 화상 상담 활성 상태
    Active,
    /// 상담 종료
    Ended,
}

/// 상담 중 채팅 메시지
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatMessage {
    pub id: String,
    pub sender_role: String,
    pub sender_name: String,
    pub message: String,
    pub timestamp: DateTime<Utc>,
}

/// 화상 상담 세션 (Room)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsultationRoom {
    pub room_id: String,
    pub counselor_id: String,
    pub counselor_name: String,
    pub department: String,
    pub customer_id: String,
    pub customer_name: String,
    pub customer_phone: Option<String>,
    pub topic: String,
    pub entry_type: ConsultationEntryType,
    pub entry_type_label: String,
    pub invite_code: Option<String>,
    pub status: RoomStatus,
    pub created_at: DateTime<Utc>,
    pub ended_at: Option<UtcDateTime>,
    pub notes: String,
    pub chat_history: Vec<ChatMessage>,
}

pub type UtcDateTime = DateTime<Utc>;

/// 대표 접속 URL 대기열 고객 정보
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WaitingCustomer {
    pub customer_id: String,
    pub customer_name: String,
    pub customer_phone: Option<String>,
    pub topic: String,
    pub requested_at: DateTime<Utc>,
}

/// 영구 저장용 데이터 구조 (`data/store.json`)
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PersistentStore {
    pub counselors: Vec<CounselorAccount>,
    pub room_history: Vec<ConsultationRoom>,
}

/// 클라이언트 -> 서버 WebSocket 메시지
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientWsMessage {
    /// 상담사 상태 변경 (Available / Away)
    SetStatus {
        status: CounselorStatus,
    },
    /// WebRTC Offer 전달
    WebrtcOffer {
        room_id: String,
        sdp: serde_json::Value,
    },
    /// WebRTC Answer 전달
    WebrtcAnswer {
        room_id: String,
        sdp: serde_json::Value,
    },
    /// WebRTC ICE Candidate 전달
    WebrtcIceCandidate {
        room_id: String,
        candidate: serde_json::Value,
    },
    /// WebRTC 연결 완료 알림
    WebrtcConnected {
        room_id: String,
    },
    /// 카메라/마이크/화면공유 상태 공유
    MediaState {
        room_id: String,
        audio_enabled: bool,
        video_enabled: bool,
        screen_sharing: bool,
    },
    /// 상담 중 텍스트 채팅
    Chat {
        room_id: String,
        message: String,
    },
    /// 상담 노트 저장 (상담사용)
    SaveNotes {
        room_id: String,
        notes: String,
    },
    /// 화상 상담 종료
    EndCall {
        room_id: String,
        reason: Option<String>,
    },
    /// 핑
    Ping,
}

/// 서버 -> 클라이언트 WebSocket 메시지
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerWsMessage {
    /// 상담사 초기 연결 완료 및 현재 상태 전달
    CounselorRegistered {
        counselor: CounselorLiveView,
        invites: Vec<InviteLink>,
        active_room: Option<ConsultationRoom>,
        waiting_queue_count: usize,
    },
    /// 상담사 상태 변경 확인
    StatusUpdated {
        status: CounselorStatus,
        status_label: String,
    },
    /// 상담사에게 새로운 고객 상담 세션이 배정됨 (초대 URL 또는 대표 URL)
    CallAssigned {
        room: ConsultationRoom,
        initiator: bool,
    },
    /// 고객에게 상담사 매칭 완료 알림 (초대 URL 또는 대표 URL)
    CustomerMatched {
        room: ConsultationRoom,
        counselor: CounselorLiveView,
        initiator: bool,
    },
    /// 대표 URL 고객이 가용 상담사를 기다리는 대기열에 등록됨
    CustomerQueued {
        position: usize,
        online_counselors: usize,
        busy_counselors: usize,
        message: String,
    },
    /// 상대방이 WebRTC 준비 완료됨 -> initiator가 Offer 생성 시작
    PeerReady {
        room_id: String,
        initiator: bool,
    },
    /// WebRTC Offer 수신
    WebrtcOffer {
        room_id: String,
        sdp: serde_json::Value,
    },
    /// WebRTC Answer 수신
    WebrtcAnswer {
        room_id: String,
        sdp: serde_json::Value,
    },
    /// WebRTC ICE Candidate 수신
    WebrtcIceCandidate {
        room_id: String,
        candidate: serde_json::Value,
    },
    /// 상대방 미디어 상태 변경
    PeerMediaState {
        room_id: String,
        audio_enabled: bool,
        video_enabled: bool,
        screen_sharing: bool,
    },
    /// 채팅 메시지 수신
    ChatMessage {
        room_id: String,
        chat: ChatMessage,
    },
    /// 상담 노트 저장 완료
    NotesSaved {
        room_id: String,
        notes: String,
    },
    /// 상담 종료 알림
    CallEnded {
        room_id: String,
        ended_by: String,
        reason: String,
    },
    /// 초대 링크 상태 업데이트 알림
    InvitesUpdated {
        invites: Vec<InviteLink>,
    },
    /// 전체 시스템 대기열/상태 브로드캐스트
    SystemMetrics {
        online_counselors: usize,
        available_counselors: usize,
        busy_counselors: usize,
        waiting_queue_count: usize,
    },
    /// 오류 메시지
    Error {
        code: String,
        message: String,
    },
    /// 퐁
    Pong,
}
