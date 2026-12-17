import {Redis} from 'ioredis';
import dotenv from 'dotenv';


dotenv.config();

const redisConfig = {
    host: process.env.REDIS_HOST || 'localhost',
    port: Number(process.env.REDIS_PORT || 6379)
};


export const redisPub = new Redis(redisConfig);

export const redisSub = new Redis(redisConfig);


redisPub.on('connect', ()=>{console.log("[Redis Pub] is connected an on")});

redisSub.on('connect',()=>{console.log("[RedisSub ] is connected and on")});


redisPub.on('error', (err)=>{console.log("[Redis Pub] error" , err)})

redisSub.on('error', (err)=>{console.log("[RedisSub ] error", err)})