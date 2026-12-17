import { Router, type Request, type Response } from 'express';
import { randomUUID } from 'crypto';
import { KAFKA_TOPICS } from '../config/kafka.js';
import { publishEvent } from '../kafka/producer.js';
import type { RideRequestEvent } from '../types/events.js';


import { prisma } from '../config/prisma.js';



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

    await prisma.ride.create({

      data: {
        id: rideRequest.rideId,
        riderId: rideRequest.riderId,
        pickupNodeId: rideRequest.dropNodeId,
        dropNodeId: rideRequest.dropNodeId,
        pickupLatitude: rideRequest.pickupLatitude,
        pickupLongitude: rideRequest.pickupLongitude,
        status: 'SEARCHING',
      }

    })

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



router.get('/:rideId', async (req: Request, res: Response) => {

  try {

    const rideId = req.params.rideId;

    if (typeof rideId !== 'string') {
      return res.status(404).json({ message: "Invalid RideId, please provide valid rideId" });
    }




    const ride = await prisma.ride.findUnique({

      where: { id: rideId },

    })

    if (!ride) {
      res.status(404).json({ error: 'Ride not found' });
      return;
    }

    res.json(ride);

  } catch (err) {

    console.error('[RideRoutes] Error fetching ride: ', err);
    res.status(500).json({ error: "failed to fetch ride" });
  }


})


router.get('/:rideId/messages', async (req, res) => {
  try {
    const messages = await prisma.chatMessage.findMany({
      where: { rideId: req.params.rideId },
      orderBy: { createdAt: 'asc' },
    });

    res.json(messages);
  } catch (err) {
    console.error('[RideRoutes] Error fetching messages:', err);
    res.status(500).json({ error: 'Failed to fetch messages' });
  }
});

// router.post('/api/rides', async(req: Request, res: Response)=>{

//   const {id,riderId, pickupNodeId,dropNodeId, pickupLatitude, pickupLongitude, status} = req.body;

//   await prisma.ride.create({

//     data: {
//       id: rideRequest.rideId,
//       riderId: rideRequest.riderId,

//     }

//   })




// })

export default router;