import "dotenv/config";
import { createClient } from "redis";
import { env } from "./utils/env.js";
import { BALANCES, type OrderStatus } from "./store/exchange-store.js";
import { ORDERBOOKS } from "./store/exchange-store.js";
import { ORDERS } from "./store/exchange-store.js";
import { FILLS } from "./store/exchange-store.js";
import { type Side, type OrderType, type Fill } from "./store/exchange-store.js";

//token = eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJ1c2VySWQiOiI3OGQ1MGQ2NS05ZGU4LTQxZTAtYWQ4Mi0xNjQ5Zjk3OTc2ZGQiLCJpYXQiOjE3Nzg3MzE4MTAsImV4cCI6MTc3OTMzNjYxMH0.xvOY-faOrwJCWQ5fC1Qssao-_Nangf09FVKemUiq4BA


export type EngineCommandType =
  | "create_order"
  | "get_depth"
  | "get_user_balance"
  | "get_order"
  | "cancel_order";

export interface EngineRequest {
  correlationId: string;
  responseQueue: string;
  type: EngineCommandType;
  payload: Record<string, unknown>;
}

export interface EngineResponse {
  correlationId: string;
  ok: boolean;
  data?: unknown;
  error?: string;
}

const brokerClient = createClient({ url: env.redisUrl }).on("error", (error) => {
  console.error("Redis broker client error", error);
});

const responseClient = createClient({ url: env.redisUrl }).on("error", (error) => {
  console.error("Redis response client error", error);
});

await Promise.all([brokerClient.connect(), responseClient.connect()]);

async function sendResponse(responseQueue: string, response: EngineResponse): Promise<void> {
  await responseClient.lPush(responseQueue, JSON.stringify(response));
}

function initUserBalance(userId : string) {
  if(!BALANCES.has(userId)) {
    BALANCES.set(userId, {
      USD : {available: 10000, locked: 0},
      BTC : {available: 20000, locked: 0}
    })
  }
}

function handleEngineRequest(message: EngineRequest): unknown {

  switch (message.type) {
    case "get_user_balance": {
      const userId = message.payload.userId as string;
      initUserBalance(userId);
      const balances = BALANCES.get(userId);

      if (balances) {
        return balances;
      }
      else {
        return {};
      }


    }

    case "get_depth": {
      const symbol = message.payload.symbol as string;
      const orderbooks = ORDERBOOKS.get(symbol);

      if (orderbooks) {

        const bids = [];
        for (const [price, orders] of orderbooks.bids.entries()) {
          let totalQty = 0;
          for (const order of orders) {
            totalQty += order.qty - order.filledQty;

          }
          bids.push({ price, qty: totalQty });
        }
        bids.sort((a, b) => b.price - a.price);

        const asks = [];
        for (const [price, orders] of orderbooks.asks.entries()) {
          let totalQty = 0;
          for (const order of orders) {
            totalQty += order.qty - order.filledQty;
          }

          asks.push({ price, qty: totalQty });
        }
        asks.sort((a, b) => a.price - b.price)


        return {
          symbol, bids, asks
        };
      }
      else {
        return { symbol, bids: [], asks: [] };
      }
    }

    case "get_order": {
      const orderId = message.payload.orderId as string;
      const orders = ORDERS.get(orderId);

      if (orders) {
        return orders;
      }

      else {
        throw new Error("order not found");
      }

    }

    case "cancel_order": {
      const orderId = message.payload.orderId as string;
      const order = ORDERS.get(orderId);

      if (!order) {
        throw new Error("Order not found");
      }
      if (order.status === "filled") {
        throw new Error("Order is already filled");
      }

      const book = ORDERBOOKS.get(order.symbol);
      if (!book) {
        throw new Error("orderbook not found");
      }
      const side = order.side === "buy" ? book.bids : book.asks;
      if (!order.price) {
        throw new Error("cannot cancel a market order");
      }
      const ordersAtPrice = side.get(order.price);
      if (!ordersAtPrice) {
        throw new Error("No orders at this price");
      }
      const updated = ordersAtPrice.filter(o => o.orderId !== orderId);

      if(updated.length === 0) {
        side.delete(order.price!);
      }
      else {
        side.set(order.price!, updated);
      }


      order.status = "cancelled";

      return { success: true };

    }

case "create_order": {
  const userId = message.payload.userId as string;
  const orderId = crypto.randomUUID();
  const type = message.payload.type as OrderType;
  const side = message.payload.side as Side;
  const symbol = message.payload.symbol as string;
  const price = message.payload.price as number | null;
  const qty = message.payload.qty as number;

  initUserBalance(userId);

  const order_record = {
    userId,
    side,
    type,
    symbol,
    price,
    qty,
    orderId,
    filledQty: 0,
    status: "open" as OrderStatus,
    fills: [] as Fill[],
    createdAt: Date.now(),
  };

  ORDERS.set(orderId, order_record);

  const findBook = ORDERBOOKS.get(symbol);
  if (!findBook) {
    ORDERBOOKS.set(symbol, { bids: new Map(), asks: new Map() });
  }
  const book = ORDERBOOKS.get(symbol)!;

  const oppositeSide = side === "buy" ? book.asks : book.bids;
  const prices = [...oppositeSide.keys()];
  prices.sort((a, b) => side === "buy" ? a - b : b - a);

  let remainingQty = qty;

  for (const p of prices) {
    if (remainingQty <= 0) break;

    if (type === "limit" && price !== null) {
      if ((side === "buy" && p > price) || (side === "sell" && p < price)) break;
    }

    const ordersAtPrice = oppositeSide.get(p);
    if (!ordersAtPrice || ordersAtPrice.length === 0) continue;

    for (const oppositeOrder of ordersAtPrice) {
      if (remainingQty <= 0) break;
      const available = oppositeOrder.qty - oppositeOrder.filledQty;
      if (available === 0) continue;
      const fillQty = Math.min(remainingQty, available);

      //FROM HERE I HAVE TO RESTART

      const fill: Fill = {
        fillId: crypto.randomUUID(),
        symbol,
        price: p,
        qty: fillQty,
        buyOrderId: side === "buy" ? orderId : oppositeOrder.orderId,
        sellOrderId: side === "sell" ? orderId : oppositeOrder.orderId,
        createdAt: Date.now(),
      };

      FILLS.push(fill);
      order_record.fills.push(fill);

      remainingQty -= fillQty;
      order_record.filledQty += fillQty;
      oppositeOrder.filledQty += fillQty;

      oppositeOrder.status = oppositeOrder.filledQty === oppositeOrder.qty ? "filled" : "partially_filled";

      const oppRecord = ORDERS.get(oppositeOrder.orderId);
      if (oppRecord) {
        oppRecord.filledQty = oppositeOrder.filledQty;
        oppRecord.status = oppositeOrder.status;
        oppRecord.fills.push(fill);
      }
    }

    const remaining = ordersAtPrice.filter(o => o.filledQty < o.qty);
    if (remaining.length === 0) {
      oppositeSide.delete(p);
    } else {
      oppositeSide.set(p, remaining);
    }
  }

  // Update order status
  if (order_record.filledQty === qty) {
    order_record.status = "filled";
  } else if (order_record.filledQty > 0) {
    order_record.status = "partially_filled";
  }

  // Place remaining qty on the book for limit orders
  if (type === "limit" && order_record.filledQty < qty && price !== null) {
    const restSide = side === "buy" ? book.bids : book.asks;
    const existing = restSide.get(price) ?? [];
    existing.push({
      orderId,
      userId,
      side,
      type: "limit",
      symbol,
      price,
      qty,
      filledQty: order_record.filledQty,
      status: order_record.status as OrderStatus,
      createdAt: order_record.createdAt,
    });
    restSide.set(price, existing);
  }

  return {
    orderId: order_record.orderId,
    status: order_record.status,
    filledQty: order_record.filledQty,
    fills: order_record.fills,
  };
}


    default:
      throw new Error("Unknown command type");

  }
  
}

console.log(`Engine listening on Redis queue: ${env.incomingQueue}`);

for (; ;) {
  const item = await brokerClient.brPop(env.incomingQueue, 0);
  if (!item) continue;

  let message: EngineRequest;

  try {
    message = JSON.parse(item.element) as EngineRequest;
  } catch {
    console.error("Skipping invalid broker message");
    continue;
  }

  try {
    const data = handleEngineRequest(message);
    await sendResponse(message.responseQueue, {
      correlationId: message.correlationId,
      ok: true,
      data,
    });
  } catch (error) {
    await sendResponse(message.responseQueue, {
      correlationId: message.correlationId,
      ok: false,
      error: error instanceof Error ? error.message : "engine_error",
    });
  }
}
