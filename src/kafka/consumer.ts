import {kafka, KAFKA_TOPICS} from '../config/kafka.js';


import type { RideMatchedEvent } from '../types/events.js';

const consumer = kafka.consumer({
    groupId: process.env.KAFKA_GROUP_ID || 'gateway-consumer-group',
})

export type RideMatchedHandler = (event: RideMatchedEvent)=> void;

export async function startConsumer(onRideMatched: RideMatchedHandler): Promise<void>{
    await consumer.connect();

    console.log('[Kafka Consumer] Connected to broker');

    await consumer.subscribe({
        topic: KAFKA_TOPICS.RIDE_MATCHED,
        fromBeginning: false,

    });

    await consumer.run({
        eachMessage: async({topic, message}) =>{
            if(!message.value) return;


            try{
                const raw = message.value.toString();


                if(topic === KAFKA_TOPICS.RIDE_MATCHED){
                    const event: RideMatchedEvent = JSON.parse(raw);
                    console.log(`[Kafka Consumer] Ride matched: rideId = ${event.rideId}, driverId=${event.driverId}`);
                    onRideMatched(event);
                }
            }catch(err){
                console.error(`[Kafka Consumer ] Failed to parse message on ${topic}:`, err);
            }
        }
    })
}


export async function disconnectConsumer(): Promise<void>{
    await consumer.disconnect();
    console.log('[Kafka Consumer] Disconnected');
}