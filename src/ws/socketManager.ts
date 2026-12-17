import { Server as HttpServer } from 'http';
import { WebSocketServer, WebSocket } from 'ws';
import { randomUUID } from 'crypto';
import { redisPub, redisSub } from '../config/redis.js';
import { KAFKA_TOPICS } from '../config/kafka.js';
import { publishEvent } from '../kafka/producer.js';
import type {
  ChatMessageEvent,
  DriverTelemetryEvent,
  RideMatchedEvent,
} from '../types/events.js';
import type { InboundWsMessage, OutboundWsMessage } from '../types/ws.js';

// Active connections keyed by userId
const clients = new Map<string, WebSocket>();

// Active chat rooms: rideId -> Set of userIds currently in that room
const roomMembers = new Map<string, Set<string>>();

export function sendToUser(userId: string, message: OutboundWsMessage): void {
  const socket = clients.get(userId);
  if (socket && socket.readyState === WebSocket.OPEN) {
    socket.send(JSON.stringify(message));
  }
}

export function broadcastRideMatched(event: RideMatchedEvent): void {
  const outbound: OutboundWsMessage = {
    type: 'RIDE_MATCHED',
    payload: event,
  };

  sendToUser(event.riderId, outbound);
  sendToUser(event.driverId, outbound);
}

async function joinChatRoom(userId: string, rideId: string): Promise<void> {
  const channel = `chat:room:${rideId}`;

  if (!roomMembers.has(rideId)) {
    roomMembers.set(rideId, new Set());
    await redisSub.subscribe(channel);
    console.log(`[Redis Sub] Subscribed to ${channel}`);
  }

  roomMembers.get(rideId)!.add(userId);
}

export function initWebSocketServer(server: HttpServer): void {
  const wss = new WebSocketServer({ server });

  // Listen for all Redis Pub/Sub messages across subscribed chat rooms
  redisSub.on('message', (channel: string, rawMessage: string) => {
    if (!channel.startsWith('chat:room:')) return;

    const rideId = channel.replace('chat:room:', '');
    const members = roomMembers.get(rideId);
    if (!members) return;

    const chatEvent: ChatMessageEvent = JSON.parse(rawMessage);
    const outbound: OutboundWsMessage = {
      type: 'CHAT_MESSAGE',
      payload: chatEvent,
    };

    for (const memberId of members) {
      sendToUser(memberId, outbound);
    }
  });

  wss.on('connection', (ws: WebSocket, req) => {
    // Expect connection URL like: ws://localhost:3000?userId=rider-1&role=RIDER
    const url = new URL(req.url || '', `http://${req.headers.host}`);
    const userId = url.searchParams.get('userId');
    const role = url.searchParams.get('role') || 'RIDER';

    if (!userId) {
      ws.close(1008, 'Missing userId query parameter');
      return;
    }

    clients.set(userId, ws);
    console.log(`[WS] Connected: userId=${userId} (${role})`);

    sendToUser(userId, {
      type: 'CONNECTED',
      payload: { userId, role },
    });

    ws.on('message', async (data) => {
      try {
        const msg: InboundWsMessage = JSON.parse(data.toString());

        switch (msg.type) {
          case 'DRIVER_TELEMETRY': {
            const event: DriverTelemetryEvent = {
              ...msg.payload,
              timestamp: new Date().toISOString(),
            };
            await publishEvent(
              KAFKA_TOPICS.DRIVER_TELEMETRY,
              event.driverId,
              event
            );
            break;
          }

          case 'JOIN_CHAT': {
            await joinChatRoom(userId, msg.payload.rideId);
            break;
          }

          case 'SEND_CHAT': {
            const chatEvent: ChatMessageEvent = {
              messageId: randomUUID(),
              rideId: msg.payload.rideId,
              senderId: msg.payload.senderId,
              senderRole: msg.payload.senderRole,
              content: msg.payload.content,
              timestamp: new Date().toISOString(),
            };

            // 1. Hot path: instant delivery via Redis Pub/Sub
            await redisPub.publish(
              `chat:room:${chatEvent.rideId}`,
              JSON.stringify(chatEvent)
            );

            // 2. Cold path: async durability via Kafka
            await publishEvent(
              KAFKA_TOPICS.CHAT_MESSAGES,
              chatEvent.rideId,
              chatEvent
            );
            break;
          }
        }
      } catch (err) {
        console.error(`[WS] Error handling message from ${userId}:`, err);
        sendToUser(userId, {
          type: 'ERROR',
          payload: { message: 'Invalid message format' },
        });
      }
    });

    ws.on('close', () => {
      clients.delete(userId);
      for (const members of roomMembers.values()) {
        members.delete(userId);
      }
      console.log(`[WS] Disconnected: userId=${userId}`);
    });
  });

  console.log('[WS] WebSocket Hub initialized');
}