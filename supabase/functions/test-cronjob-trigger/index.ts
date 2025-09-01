import "jsr:@supabase/functions-js/edge-runtime.d.ts";
import { createClient } from 'npm:@supabase/supabase-js';
import { SupabaseQueueDriver, Consumer } from "npm:consumer-pgmq";
const supabase = createClient(process.env.SUPABASE_URL, process.env.SUPABASE_SERVICE_ROLE_KEY, {
  db: {
    schema: 'pgmq_public'
  }
});
const supabaseQueueDriver = new SupabaseQueueDriver(supabase);

function handlerMessage(message: { [key: string]: any }) {
  console.log("Start processing the message");
  console.log(message);
}

const consumer = new Consumer(
  {
    queueName: 'subscriptions',
    visibilityTime: 30,
    consumeType: "read",
    poolSize: 8,
    timeMsWaitBeforeNextPolling: 1000,
    enabledPolling: false
  },
  handlerMessage,
  supabaseQueueDriver
);

Deno.serve(async (req) => {
  consumer.on('finish', (message) => {
    console.log('Consumed message =>', message);
  });
  consumer.on("abort-error", (err) => {
    console.error("Abort error =>", err);
  });
  await consumer.start();
  console.log("Finish process all 8 messages");
  return new Response(JSON.stringify({}), {
    headers: {
      'Content-Type': 'application/json',
      'Connection': 'keep-alive'
    }
  });
});
