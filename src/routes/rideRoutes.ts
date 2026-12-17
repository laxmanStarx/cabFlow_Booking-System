import { Router, type Request, type Response } from 'express';
import { randomUUID } from 'crypto';
import { KAFKA_TOPICS } from '../config/kafka.js';
import { publishEvent } from '../kafka/producer.js';
import type { RideRequestEvent } from '../types/events.js';

const router = Router();

router.post('/', async (req: Request, res: Response) => {
  try {
    const { riderId, pickupNodeId, dropNodeId, pickupLatitude, pickupLongitude } = req.body;

    if (
      !riderId ||
      !pickupNodeId ||
      !dropNodeId ||
      pickupLatitude == null ||
      pickupLongitude == null
    ) {
      return res.status(400).json({
        error:
          'Missing required fields: riderId, pickupNode, dropoffNode, pickupLat, pickupLng',
      });
    }

    const rideRequest: RideRequestEvent = {
      rideId: randomUUID(),
      riderId,
      pickupNodeId,
      dropNodeId,
      pickupLatitude,
      pickupLongitude,
      
      timestamp: new Date().toISOString(),
    };

    await publishEvent(
      KAFKA_TOPICS.RIDE_REQUESTS,
      rideRequest.rideId,
      rideRequest
    );

    return res.status(202).json({
      message: 'Ride request queued for dispatch',
      status: 'SEARCHING',
      rideRequest,
    });
  } catch (error) {
    console.error('[RideRoutes] Failed to publish ride request:', error);
    return res.status(500).json({ error: 'Internal server error' });
  }
});

export default router;