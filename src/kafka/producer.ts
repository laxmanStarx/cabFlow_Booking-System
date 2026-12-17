import {Partitioners} from 'kafkajs';

import {kafka} from '../config/kafka.js';


const producer = kafka.producer({
    createPartitioner: Partitioners.LegacyPartitioner,

})

let isConnected = false;

export async function connectProducer(): Promise<void> {

    if(isConnected) return;

    await producer.connect();

    isConnected = true;

    console.log('[Kafka Producer] Connected to broker');
}

export async function publishEvent<T>(topic: string, key: string, payload: T): Promise<void>{
    if (!isConnected){
        throw new Error('Kafka Producer is not connected');

    }

    console.log('[Kafka Producer] Sending raw JSON:', JSON.stringify(payload));

    await producer.send({
        topic,
        messages: [
            {
                key,
                value: JSON.stringify(payload),
            },
        ],
    });
}

export async function disconnectProducer(): Promise<void> {

    if(!isConnected) return;

    await producer.disconnect();

    isConnected = false;

    console.log('[Kafka Producer] Disconnected');

}