import type { ChatMessageEvent, RideMatchedEvent } from './events.js';

// Client -> Server inbound frames
export type InboundWsMessage =
   {
      type: 'DRIVER_TELEMETRY';
      payload: {
        driverId: string;
        lat: number;
        lng: number;
        speedKmh: number;
      };
    }

   |{
      type: 'JOIN_CHAT';
      payload: {
        rideId: string;
      };
    }
  | {
      type: 'SEND_CHAT';
      payload: {
        rideId: string;
        senderId: string;
        senderRole: 'RIDER' | 'DRIVER';
        content: string;
      };
    };

// Server -> Client outbound frames
export type OutboundWsMessage =
  | { type: 'CONNECTED'; payload: { userId: string; role: string } }
  | { type: 'RIDE_MATCHED'; payload: RideMatchedEvent }
  | { type: 'CHAT_MESSAGE'; payload: ChatMessageEvent }
  | { type: 'ERROR'; payload: { message: string } };