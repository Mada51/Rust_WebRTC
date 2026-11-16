/**
 * WebRTC Media & PeerConnection Engine for Rust WebRTC Video Consultation Solution
 * - Supports real camera/microphone via getUserMedia
 * - Supports automatic or manual fallback to live HD Canvas + WebAudio synthetic MediaStream
 *   so 1:1 WebRTC video/audio RTP streaming works even without a physical webcam or across multiple tabs on one PC.
 */

window.TeleConsultWebRTC = (function () {
  const RTC_CONFIG = {
    iceServers: [
      { urls: 'stun:stun.l.google.com:19302' },
      { urls: 'stun:stun1.l.google.com:19302' }
    ]
  };

  function showToast(message) {
    let container = document.getElementById('toast-container');
    if (!container) {
      container = document.createElement('div');
      container.id = 'toast-container';
      container.className = 'toast-container';
      document.body.appendChild(container);
    }
    const toast = document.createElement('div');
    toast.className = 'toast';
    toast.textContent = message;
    container.appendChild(toast);
    setTimeout(() => {
      toast.remove();
    }, 3600);
  }

  /**
   * Generates a live 30fps HD Canvas video track + subtle WebAudio track
   * for testing or fallback when physical camera is unavailable or busy.
   */
  function createSyntheticStream({ role, name, subtitle }) {
    const canvas = document.createElement('canvas');
    canvas.width = 640;
    canvas.height = 360;
    const ctx = canvas.getContext('2d');

    const isCounselor = role === 'counselor';
    let frame = 0;

    const timerId = setInterval(() => {
      frame++;
      // Background gradient
      const grad = ctx.createLinearGradient(0, 0, canvas.width, canvas.height);
      if (isCounselor) {
        grad.addColorStop(0, '#0f2027');
        grad.addColorStop(0.5, '#203a43');
        grad.addColorStop(1, '#2c5364');
      } else {
        grad.addColorStop(0, '#141e30');
        grad.addColorStop(1, '#243b55');
      }
      ctx.fillStyle = grad;
      ctx.fillRect(0, 0, canvas.width, canvas.height);

      // Subtle animated audio wave rings around avatar
      const cx = canvas.width / 2;
      const cy = canvas.height / 2 - 18;
      const pulse = Math.sin(frame * 0.12) * 8;

      ctx.strokeStyle = isCounselor ? 'rgba(56, 189, 248, 0.25)' : 'rgba(52, 211, 153, 0.25)';
      ctx.lineWidth = 3;
      ctx.beginPath();
      ctx.arc(cx, cy, 58 + pulse, 0, Math.PI * 2);
      ctx.stroke();

      ctx.beginPath();
      ctx.arc(cx, cy, 72 + pulse * 1.4, 0, Math.PI * 2);
      ctx.stroke();

      // Avatar circle
      ctx.fillStyle = isCounselor ? '#0284c7' : '#059669';
      ctx.beginPath();
      ctx.arc(cx, cy, 48, 0, Math.PI * 2);
      ctx.fill();

      // Initials / Title inside avatar
      ctx.fillStyle = '#ffffff';
      ctx.font = 'bold 26px "Noto Sans KR", sans-serif';
      ctx.textAlign = 'center';
      ctx.textBaseline = 'middle';
      const initial = (name || (isCounselor ? '상담' : '고객')).slice(0, 2);
      ctx.fillText(initial, cx, cy);

      // Name & Role Subtitle
      ctx.fillStyle = '#f8fafc';
      ctx.font = 'bold 20px "Noto Sans KR", sans-serif';
      ctx.fillText(name || (isCounselor ? '전담 상담사' : '상담 고객'), cx, cy + 76);

      ctx.fillStyle = '#94a3b8';
      ctx.font = '500 14px "Noto Sans KR", sans-serif';
      ctx.fillText(subtitle || (isCounselor ? 'WebRTC 실시간 상담 스트림' : '고객 화상 연결 스트림'), cx, cy + 102);

      // Live Telemetry Bar at Top
      ctx.fillStyle = 'rgba(15, 23, 42, 0.72)';
      ctx.fillRect(16, 14, 215, 30);
      ctx.fillStyle = '#22c55e';
      ctx.beginPath();
      ctx.arc(30, 29, 5, 0, Math.PI * 2);
      ctx.fill();

      ctx.fillStyle = '#e2e8f0';
      ctx.font = '600 12px "JetBrains Mono", monospace';
      ctx.textAlign = 'left';
      const nowStr = new Date().toLocaleTimeString('ko-KR', { hour12: false });
      ctx.fillText(`WEBRTC LIVE · ${nowStr}`, 42, 30);

      // Equalizer bars at bottom right
      for (let i = 0; i < 12; i++) {
        const barH = 6 + Math.abs(Math.sin(frame * 0.18 + i * 0.6)) * 20;
        ctx.fillStyle = isCounselor ? '#38bdf8' : '#34d399';
        ctx.fillRect(canvas.width - 110 + i * 7, canvas.height - 22 - barH, 4, barH);
      }
    }, 33);

    const stream = canvas.captureStream(30);

    // Add silent/low-gain WebAudio track so RTCPeerConnection negotiates both audio & video m-lines
    try {
      const AudioCtx = window.AudioContext || window.webkitAudioContext;
      if (AudioCtx) {
        const audioCtx = new AudioCtx();
        const osc = audioCtx.createOscillator();
        const gain = audioCtx.createGain();
        gain.gain.value = 0.0001; // Virtually silent
        osc.connect(gain);
        const dest = audioCtx.createMediaStreamDestination();
        gain.connect(dest);
        osc.start();
        const audioTrack = dest.stream.getAudioTracks()[0];
        if (audioTrack) {
          stream.addTrack(audioTrack);
        }
      }
    } catch (_e) {
      // Ignore audio context restriction
    }

    stream._cleanupSynthetic = () => clearInterval(timerId);
    stream._isSynthetic = true;
    return stream;
  }

  /**
   * Acquires real camera/mic if preferRealCamera is true and available,
   * otherwise falls back cleanly to synthetic HD WebRTC stream.
   */
  async function acquireMediaStream({ preferRealCamera = false, role = 'counselor', name = '', subtitle = '' }) {
    if (preferRealCamera && navigator.mediaDevices && navigator.mediaDevices.getUserMedia) {
      try {
        const realStream = await navigator.mediaDevices.getUserMedia({
          video: { width: { ideal: 640 }, height: { ideal: 360 } },
          audio: true
        });
        realStream._isSynthetic = false;
        return realStream;
      } catch (err) {
        showToast('실제 카메라/마이크 접근이 불가하여 가상 HD 스트림 모드로 전환되었습니다.');
      }
    }
    return createSyntheticStream({ role, name, subtitle });
  }

  /**
   * Manages a 1:1 RTCPeerConnection over our Rust WebSocket signaling channel
   */
  class PeerSessionManager {
    constructor({ roomId, initiator, localStream, sendWs, onRemoteStream, onConnectionStateChange }) {
      this.roomId = roomId;
      this.initiator = initiator;
      this.localStream = localStream;
      this.sendWs = sendWs;
      this.onRemoteStream = onRemoteStream;
      this.onConnectionStateChange = onConnectionStateChange;

      this.pc = new RTCPeerConnection(RTC_CONFIG);
      this.remoteStream = new MediaStream();
      this.pendingCandidates = [];
      this.remoteDescSet = false;
      this.makingOffer = false;

      this._setupPeerConnection();
    }

    _setupPeerConnection() {
      // Add local tracks
      if (this.localStream) {
        for (const track of this.localStream.getTracks()) {
          this.pc.addTrack(track, this.localStream);
        }
      }

      // Remote tracks
      this.pc.ontrack = (event) => {
        if (event.streams && event.streams[0]) {
          this.onRemoteStream(event.streams[0]);
        } else {
          this.remoteStream.addTrack(event.track);
          this.onRemoteStream(this.remoteStream);
        }
      };

      // Local ICE Candidate -> send via WebSocket
      this.pc.onicecandidate = (event) => {
        if (event.candidate) {
          this.sendWs({
            type: 'webrtc_ice_candidate',
            room_id: this.roomId,
            candidate: event.candidate.toJSON ? event.candidate.toJSON() : event.candidate
          });
        }
      };

      this.pc.onconnectionstatechange = () => {
        const state = this.pc.connectionState;
        if (this.onConnectionStateChange) {
          this.onConnectionStateChange(state);
        }
        if (state === 'connected') {
          this.sendWs({
            type: 'webrtc_connected',
            room_id: this.roomId
          });
        }
      };

      this.pc.oniceconnectionstatechange = () => {
        const iceState = this.pc.iceConnectionState;
        if (iceState === 'connected' || iceState === 'completed') {
          if (this.onConnectionStateChange) {
            this.onConnectionStateChange('connected');
          }
        }
      };
    }

    async startOfferIfInitiator() {
      if (!this.initiator) return;
      try {
        this.makingOffer = true;
        const offer = await this.pc.createOffer({
          offerToReceiveAudio: true,
          offerToReceiveVideo: true
        });
        await this.pc.setLocalDescription(offer);
        this.sendWs({
          type: 'webrtc_offer',
          room_id: this.roomId,
          sdp: this.pc.localDescription
        });
      } catch (err) {
        console.error('Error creating WebRTC offer:', err);
      } finally {
        this.makingOffer = false;
      }
    }

    async handleRemoteOffer(sdp) {
      try {
        await this.pc.setRemoteDescription(new RTCSessionDescription(sdp));
        this.remoteDescSet = true;
        await this._flushPendingCandidates();

        const answer = await this.pc.createAnswer();
        await this.pc.setLocalDescription(answer);
        this.sendWs({
          type: 'webrtc_answer',
          room_id: this.roomId,
          sdp: this.pc.localDescription
        });
      } catch (err) {
        console.error('Error handling WebRTC offer:', err);
      }
    }

    async handleRemoteAnswer(sdp) {
      try {
        await this.pc.setRemoteDescription(new RTCSessionDescription(sdp));
        this.remoteDescSet = true;
        await this._flushPendingCandidates();
      } catch (err) {
        console.error('Error handling WebRTC answer:', err);
      }
    }

    async handleRemoteCandidate(candidate) {
      if (!candidate) return;
      try {
        if (this.remoteDescSet) {
          await this.pc.addIceCandidate(new RTCIceCandidate(candidate));
        } else {
          this.pendingCandidates.push(candidate);
        }
      } catch (err) {
        console.warn('Error adding ICE candidate:', err);
      }
    }

    async _flushPendingCandidates() {
      while (this.pendingCandidates.length > 0) {
        const cand = this.pendingCandidates.shift();
        try {
          await this.pc.addIceCandidate(new RTCIceCandidate(cand));
        } catch (e) {
          console.warn('Failed to add buffered ICE candidate:', e);
        }
      }
    }

    async replaceVideoTrack(newVideoTrack) {
      const sender = this.pc.getSenders().find((s) => s.track && s.track.kind === 'video');
      if (sender && newVideoTrack) {
        await sender.replaceTrack(newVideoTrack);
      }
    }

    close() {
      try {
        this.pc.close();
      } catch (_e) {}
    }
  }

  return {
    showToast,
    createSyntheticStream,
    acquireMediaStream,
    PeerSessionManager
  };
})();
