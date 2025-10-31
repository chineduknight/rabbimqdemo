import dotenv from "dotenv";
import express, { Request, Response } from "express";
import { publishToExchange, publishToQueue, getPublishChannel } from "./rabbit";

dotenv.config();

const app = express();
app.use(express.json());

const PORT: number = Number(process.env.HTTP_PORT ?? 3000);

app.get("/health", async (_req: Request, res: Response) => {
  try {
    await getPublishChannel();
    res.json({ ok: true });
  } catch (e) {
    res.status(500).json({ ok: false, error: (e as Error).message });
  }
});

app.post("/publish/queue", async (req: Request, res: Response) => {
  try {
    const body = req.body ?? {};
    await publishToQueue({
      ...body,
      _meta: { publishedAt: new Date().toISOString(), kind: "queue" },
    });
    res.status(202).json({ ok: true, queued: true });
  } catch (e) {
    console.error(e);
    res.status(500).json({ ok: false, error: (e as Error).message });
  }
});

app.post("/publish/exchange", async (req: Request, res: Response) => {
  try {
    const body = req.body ?? {};
    await publishToExchange({
      ...body,
      _meta: { publishedAt: new Date().toISOString(), kind: "exchange" },
    });
    res.status(202).json({ ok: true, published: true });
  } catch (e) {
    console.error(e);
    res.status(500).json({ ok: false, error: (e as Error).message });
  }
});

app.listen(PORT, () => {
  console.log(`HTTP server listening on http://localhost:${PORT}`);
});
