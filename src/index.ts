import http from 'http';
import express, { type Request, type Response } from 'express';
import dotenv from 'dotenv';
import rideRoutes from './routes/rideRoutes.js';
import { connectProducer, disconnectProducer } from './kafka/producer.js';
import { startConsumer, disconnectConsumer } from './kafka/consumer.js';
import { initWebSocketServer, broadcastRideMatched } from './ws/socketManager.js';
import { redisPub, redisSub } from './config/redis.js';

dotenv.config();

const PORT = Number(process.env.PORT) || 3000;

const app = express();
app.use(express.json());

// Health check & REST routes
app.get('/health', (_req: Request, res: Response) => {
    res.status(200).json({ status: 'ok', service: 'cabflow-gateway' });
});

app.use('/api/rides', rideRoutes);

// Single HTTP server shared between Express and WebSockets
const server = http.createServer(app);

async function bootstrap(): Promise<void> {
    try {
        // 1. Attach WebSocket server to the HTTP server
        initWebSocketServer(server);

        // 2. Connect Kafka producer before accepting HTTP/WS traffic
        await connectProducer();

        // 3. Start Kafka consumer and inject the WS match broadcaster
        await startConsumer(broadcastRideMatched);

        // 4. Start listening on the shared HTTP + WS port
        server.listen(PORT, () => {
            console.log(`[Gateway] Server listening on http://localhost:${PORT}`);
        });
    } catch (error) {
        console.error('[Gateway] Fatal error during startup:', error);
        process.exit(1);
    }
}

async function shutdown(signal: string): Promise<void> {
    console.log(`\n[Gateway] Received ${signal}. Shutting down gracefully...`);
    try {
        await disconnectConsumer();
        await disconnectProducer();
        await redisPub.quit();
        await redisSub.quit();
        server.close(() => {
            console.log('[Gateway] HTTP/WS server closed.');
            process.exit(0);
        });
    } catch (error) {
        console.error('[Gateway] Error during shutdown:', error);
        process.exit(1);
    }
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

bootstrap();