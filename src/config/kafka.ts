import { Kafka, logLevel } from 'kafkajs';
import dotenv from 'dotenv';

dotenv.config();

export const KAFKA_TOPICS = {
  RIDE_REQUESTS: 'ride.requests.v1',
  RIDE_MATCHED: 'ride.matched.v1',
  DRIVER_TELEMETRY: 'driver.telemetry.v1',
  CHAT_MESSAGES: 'chat.messages.v1',
} as const;

const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');

export const kafka = new Kafka({
  clientId: process.env.KAFKA_CLIENT_ID || 'cabflow-gateway',
  brokers,
  logLevel: logLevel.WARN,
});