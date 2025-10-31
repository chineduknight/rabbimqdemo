import dotenv from "dotenv";
import { createConsumerChannel } from "./rabbit";
import type { ConsumeMessage } from "amqplib";

dotenv.config();

async function main(): Promise<void> {
  const ch = await createConsumerChannel();

  const QUEUE_NAME = process.env.QUEUE_NAME!;
  const EXCHANGE_QUEUE = process.env.EXCHANGE_QUEUE!;

  const handle =
    (label: string) =>
    (msg: ConsumeMessage | null): void => {
      if (!msg) return;
      try {
        const text = msg.content?.toString("utf8") ?? "";
        const data = text ? JSON.parse(text) : text;
        console.log(`[${new Date().toISOString()}] ${label} ->`, data);
        ch.ack(msg);
      } catch (err) {
        console.error(`[consumer error] ${label}`, err);
        ch.nack(msg, false, false); // drop; swap to true to requeue
      }
    };

  await ch.consume(QUEUE_NAME, handle(`QUEUE:${QUEUE_NAME}`), { noAck: false });
  await ch.consume(EXCHANGE_QUEUE, handle(`QUEUE:${EXCHANGE_QUEUE}`), {
    noAck: false,
  });

  console.log("Consumer ready. Listening on both queues…");
}

main().catch((e) => {
  console.error("Fatal consumer error:", e);
  process.exit(1);
});
