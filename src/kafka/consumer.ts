import { kafka, KAFKA_TOPICS } from '../config/kafka.js';
import { prisma } from '../config/prisma.js';
import type { ChatMessageEvent, RideMatchedEvent } from '../types/events.js';

const consumer = kafka.consumer({
    groupId: process.env.KAFKA_GROUP_ID || 'gateway-consumer-group',
});

export type RideMatchedHandler = (event: RideMatchedEvent) => void;

export async function startConsumer(
    onRideMatched: RideMatchedHandler
): Promise<void> {
    await consumer.connect();
    console.log('[Kafka Consumer] Connected to broker');

    await consumer.subscribe({
        topics: [KAFKA_TOPICS.RIDE_MATCHED, KAFKA_TOPICS.CHAT_MESSAGES],
        fromBeginning: false,
    });

    await consumer.run({
        eachMessage: async ({ topic, message }) => {
            if (!message.value) return;

            try {
                const raw = message.value.toString();

                if (topic === KAFKA_TOPICS.RIDE_MATCHED) {
                    const event: RideMatchedEvent = JSON.parse(raw);
                    console.log(
                        `[Kafka Consumer] Ride matched: rideId=${event.rideId}, driverId=${event.driverId}`
                    );

                    // Update the ride row in Neon PostgreSQL
                    await prisma.ride.update({
                        where: { id: event.rideId },
                        data: {
                            driverId: event.driverId,
                            status: 'MATCHED',
                            route: event.route ? JSON.parse(JSON.stringify(event.route)) : undefined,
                        },
                    });

                    onRideMatched(event);
                } else if (topic === KAFKA_TOPICS.CHAT_MESSAGES) {
                    const chatEvent: ChatMessageEvent = JSON.parse(raw);

                    // Save chat message asynchronously (idempotent via messageId)
                    await prisma.chatMessage.upsert({
                        where: { id: chatEvent.messageId },
                        update: {},
                        create: {
                            id: chatEvent.messageId,
                            rideId: chatEvent.rideId,
                            senderId: chatEvent.senderId,
                            senderRole: chatEvent.senderRole,
                            content: chatEvent.content,
                        },
                    });

                    console.log(
                        `[Kafka Consumer] Saved chat message: ${chatEvent.messageId} for ride${chatEvent.rideId}`
                    );
                }
            } catch (err) {
                console.error(
                    `[Kafka Consumer] Failed to process message on ${topic}:`,
                    err
                );
            }
        },
    });
}

export async function disconnectConsumer(): Promise<void> {
    await consumer.disconnect();
    console.log('[Kafka Consumer] Disconnected');
}