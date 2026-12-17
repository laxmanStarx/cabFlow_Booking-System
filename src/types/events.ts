export interface RideRequestEvent {
  rideId: string;
  riderId: string;
  pickupNodeId: string;       // e.g., "Koramangala"
  dropNodeId: string;      // e.g., "ElectronicCity"
  pickupLatitude: number;
  pickupLongitude: number;
  timestamp: string;
}

export interface RouteResult {
  path: string[];           // e.g., ["Koramangala", "SilkBoard", "ElectronicCity"]
  totalDistanceKm: number;
  estimatedDurationMinutes: number;
}

export interface RideMatchedEvent {
  rideId: string;
  riderId: string;
  driverId: string;
  route: RouteResult;
  matchedAt: string;
}

export interface DriverTelemetryEvent {
  driverId: string;
  lat: number;
  lng: number;
  speedKmh: number;
  timestamp: string;
}

export interface ChatMessageEvent {
  messageId: string;
  rideId: string;
  senderId: string;
  senderRole: 'RIDER' | 'DRIVER';
  content: string;
  timestamp: string;
}