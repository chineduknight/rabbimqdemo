import dotenv from "dotenv";
import {
  connect,
  type Connection,
  type Channel,
  type ConfirmChannel,
  type Options,
} from "amqplib";

dotenv.config();

const AMQP_URL =
  process.env.RABBITMQ_URL ?? "amqp://guest:guest@localhost:5672";

const PRIMARY_QUEUE = process.env.QUEUE_NAME ?? "app.queue";
const PRIMARY_EXCHANGE = process.env.EXCHANGE_NAME ?? "app.exchange";
const PRIMARY_EXCHANGE_TYPE =
  (process.env.EXCHANGE_TYPE as "direct" | "fanout" | "topic" | "headers") ??
  "direct";
const EXCHANGE_DELIVERY_QUEUE =
  process.env.EXCHANGE_QUEUE ?? "app.exchange.queue";
const EVENTS_ROUTING_KEY = process.env.ROUTING_KEY ?? "events";

const PREFETCH_COUNT = 10;

/**
 * Lazy singletons avoid null-state and races:
 * - First call creates the resource.
 * - Subsequent calls reuse it.
 * - On connection close, we reset so a future call can recreate it.
 */
let connectionPromise: any = null;
let publishChannelPromise: Promise<ConfirmChannel> | null = null;

export async function getBrokerConnection(): Promise<Connection> {
  if (!connectionPromise) {
    connectionPromise = (async () => {
      const connection = await connect(AMQP_URL);

      connection.on("close", () => {
        console.error("[RabbitMQ] Connection closed.");
        connectionPromise = null;
        publishChannelPromise = null;
      });

      connection.on("error", (err) => {
        console.error("[RabbitMQ] Connection error:", err);
      });

      return connection;
    })();
  }
  return connectionPromise;
}

export async function getConfirmPublishingChannel(): Promise<ConfirmChannel> {
  if (!publishChannelPromise) {
    publishChannelPromise = (async () => {
      const connection: any = await getBrokerConnection();
      const channel = await connection.createConfirmChannel();

      await channel.assertQueue(PRIMARY_QUEUE, { durable: true });
      await channel.assertExchange(PRIMARY_EXCHANGE, PRIMARY_EXCHANGE_TYPE, {
        durable: true,
      });
      await channel.assertQueue(EXCHANGE_DELIVERY_QUEUE, { durable: true });
      await channel.bindQueue(
        EXCHANGE_DELIVERY_QUEUE,
        PRIMARY_EXCHANGE,
        EVENTS_ROUTING_KEY
      );

      return channel;
    })();
  }
  return publishChannelPromise;
}

/**
 * Publish a JSON-serializable payload directly to the primary queue.
 * Returns true if the message was buffered locally (broker confirm is awaited).
 */
export async function publishJsonToPrimaryQueue(
  payload: unknown,
  options: Options.Publish = {}
): Promise<boolean> {
  const channel = await getConfirmPublishingChannel();
  const body = Buffer.from(JSON.stringify(payload));
  const accepted = channel.sendToQueue(PRIMARY_QUEUE, body, {
    persistent: true,
    contentType: "application/json",
    ...options,
  });
  await channel.waitForConfirms();
  return accepted;
}

/**
 * Publish a JSON-serializable payload to the primary exchange with a routing key.
 * A bound queue (EXCHANGE_DELIVERY_QUEUE) receives the message.
 */
export async function publishJsonToPrimaryExchange(
  payload: unknown,
  routingKey: string = EVENTS_ROUTING_KEY,
  options: Options.Publish = {}
): Promise<boolean> {
  const channel = await getConfirmPublishingChannel();
  const body = Buffer.from(JSON.stringify(payload));
  const accepted = channel.publish(PRIMARY_EXCHANGE, routingKey, body, {
    persistent: true,
    contentType: "application/json",
    ...options,
  });
  await channel.waitForConfirms();
  return accepted;
}

/**
 * Create a regular Channel for consuming from both queues.
 * Prefetch keeps work fair; topology assertions guarantee queues exist.
 */
export async function createConsumerChannel(): Promise<Channel> {
  const connection: any = await getBrokerConnection();
  const channel = await connection.createChannel();

  await channel.assertQueue(PRIMARY_QUEUE, { durable: true });
  await channel.assertExchange(PRIMARY_EXCHANGE, PRIMARY_EXCHANGE_TYPE, {
    durable: true,
  });
  await channel.assertQueue(EXCHANGE_DELIVERY_QUEUE, { durable: true });
  await channel.bindQueue(
    EXCHANGE_DELIVERY_QUEUE,
    PRIMARY_EXCHANGE,
    EVENTS_ROUTING_KEY
  );

  channel.prefetch(PREFETCH_COUNT);
  return channel;
}

export const getConnection = getBrokerConnection;
export const getPublishChannel = getConfirmPublishingChannel;
export const publishToQueue = publishJsonToPrimaryQueue;
export const publishToExchange = publishJsonToPrimaryExchange;
