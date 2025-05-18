import debug from "debug";
import express from "express";
import http from "http";
import { Server as SocketIO } from "socket.io";
import { openDb } from "./db";
import cors from "cors";

type UserToFollow = {
  socketId: string;
  username: string;
};
type OnUserFollowedPayload = {
  userToFollow: UserToFollow;
  action: "FOLLOW" | "UNFOLLOW";
};

const serverDebug = debug("server");
const ioDebug = debug("io");
const socketDebug = debug("socket");

require("dotenv").config(
  process.env.NODE_ENV !== "development"
    ? { path: ".env.production" }
    : { path: ".env.development" },
);

const app = express();
const port =
  process.env.PORT || (process.env.NODE_ENV !== "development" ? 80 : 3002); // default port to listen

app.use(cors());
app.use(express.static("public"));
app.use(express.json());

app.get("/", (req, res) => {
  res.send("Excalidraw collaboration server is up :)");
});

app.get("/Sessions", async (req, res) => {
  try {
    const db = await openDb();
    const sessions = await db.all(
      "SELECT * FROM sessions ORDER BY createdAt DESC",
    );
    await db.close();
    res.json(sessions);
  } catch (error) {
    console.error("Failed to get sessions:", error);
    res.status(500).send("Failed to get sessions");
  }
});

app.get("/Sessions/:id", async (req, res) => {
  try {
    const { id } = req.params;
    const db = await openDb();
    const session = await db.get("SELECT * FROM sessions WHERE id = ?", id);
    await db.close();
    if (session) {
      res.json(session);
    } else {
      res.status(404).send("Session not found");
    }
  } catch (error) {
    console.error("Failed to get session by id:", error);
    res.status(500).send("Failed to get session by id");
  }
});

app.post("/Sessions", async (req, res) => {
  const { id, name, url, description } = req.body;

  if (!id) {
    return res.status(400).send("Missing required field: id");
  }

  let db;
  try {
    db = await openDb();
    const operationTimestamp = Date.now();

    const existingSession = await db.get(
      "SELECT * FROM sessions WHERE id = ?",
      id,
    );

    if (existingSession) {
      const fieldsToUpdate: string[] = [];
      const valuesToUpdate: any[] = [];

      if (name !== undefined) {
        fieldsToUpdate.push("name = ?");
        valuesToUpdate.push(name);
      }
      if (url !== undefined) {
        fieldsToUpdate.push("url = ?");
        valuesToUpdate.push(url);
      }
      if (description !== undefined) {
        fieldsToUpdate.push("description = ?");
        valuesToUpdate.push(description);
      }

      fieldsToUpdate.push("updatedAt = ?");
      valuesToUpdate.push(operationTimestamp);

      if (fieldsToUpdate.length > 1) {
        const updateQuery = `UPDATE sessions SET ${fieldsToUpdate.join(
          ", ",
        )} WHERE id = ?`;
        valuesToUpdate.push(id);
        await db.run(updateQuery, ...valuesToUpdate);
      } else if (fieldsToUpdate.length > 0) {
        const updateQuery = `UPDATE sessions SET ${fieldsToUpdate.join(
          ", ",
        )} WHERE id = ?`;
        valuesToUpdate.push(id);
        await db.run(updateQuery, ...valuesToUpdate);
      }
    } else {
      if (name === undefined || url === undefined) {
        return res
          .status(400)
          .send("For new sessions, 'name' and 'url' are required.");
      }
      await db.run(
        "INSERT INTO sessions (id, name, url, createdAt, updatedAt, description) VALUES (?, ?, ?, ?, ?, ?)",
        id,
        name,
        url,
        operationTimestamp,
        operationTimestamp,
        description,
      );
    }

    const session = await db.get("SELECT * FROM sessions WHERE id = ?", id);

    if (!session) {
      return res
        .status(500)
        .send("Failed to retrieve session after operation.");
    }
    res.status(200).json(session);
  } catch (error: any) {
    console.error("Failed to create or update session:", error);
    if (
      error &&
      error.message &&
      typeof error.message === "string" &&
      (error.message.includes("NOT NULL constraint failed: sessions.name") ||
        error.message.includes("NOT NULL constraint failed: sessions.url"))
    ) {
      return res
        .status(400)
        .send(
          "For new sessions, 'name' and 'url' are required and cannot be null.",
        );
    }
    res.status(500).send("Failed to create or update session");
  } finally {
    if (db) {
      await db.close();
    }
  }
});

const server = http.createServer(app);

server.listen(port, () => {
  serverDebug(`listening on port: ${port}`);
});

try {
  const io = new SocketIO(server, {
    transports: ["websocket", "polling"],
    cors: {
      allowedHeaders: ["Content-Type", "Authorization"],
      origin: process.env.CORS_ORIGIN || "*",
      credentials: true,
    },
    allowEIO3: true,
  });

  io.on("connection", (socket) => {
    ioDebug("connection established!");
    io.to(`${socket.id}`).emit("init-room");
    socket.on("join-room", async (roomID) => {
      socketDebug(`${socket.id} has joined ${roomID}`);
      await socket.join(roomID);
      const sockets = await io.in(roomID).fetchSockets();
      if (sockets.length <= 1) {
        io.to(`${socket.id}`).emit("first-in-room");
      } else {
        socketDebug(`${socket.id} new-user emitted to room ${roomID}`);
        socket.broadcast.to(roomID).emit("new-user", socket.id);
      }

      io.in(roomID).emit(
        "room-user-change",
        sockets.map((socket) => socket.id),
      );
    });

    socket.on(
      "server-broadcast",
      (roomID: string, encryptedData: ArrayBuffer, iv: Uint8Array) => {
        socketDebug(`${socket.id} sends update to ${roomID}`);
        socket.broadcast.to(roomID).emit("client-broadcast", encryptedData, iv);
      },
    );

    socket.on(
      "server-volatile-broadcast",
      (roomID: string, encryptedData: ArrayBuffer, iv: Uint8Array) => {
        socketDebug(`${socket.id} sends volatile update to ${roomID}`);
        socket.volatile.broadcast
          .to(roomID)
          .emit("client-broadcast", encryptedData, iv);
      },
    );

    socket.on("user-follow", async (payload: OnUserFollowedPayload) => {
      const roomID = `follow@${payload.userToFollow.socketId}`;

      switch (payload.action) {
        case "FOLLOW": {
          await socket.join(roomID);

          const sockets = await io.in(roomID).fetchSockets();
          const followedBy = sockets.map((socket) => socket.id);

          io.to(payload.userToFollow.socketId).emit(
            "user-follow-room-change",
            followedBy,
          );

          break;
        }
        case "UNFOLLOW": {
          await socket.leave(roomID);

          const sockets = await io.in(roomID).fetchSockets();
          const followedBy = sockets.map((socket) => socket.id);

          io.to(payload.userToFollow.socketId).emit(
            "user-follow-room-change",
            followedBy,
          );

          break;
        }
      }
    });

    socket.on("disconnecting", async () => {
      socketDebug(`${socket.id} has disconnected`);
      for (const roomID of Array.from(socket.rooms)) {
        const otherClients = (await io.in(roomID).fetchSockets()).filter(
          (_socket) => _socket.id !== socket.id,
        );

        const isFollowRoom = roomID.startsWith("follow@");

        if (!isFollowRoom && otherClients.length > 0) {
          socket.broadcast.to(roomID).emit(
            "room-user-change",
            otherClients.map((socket) => socket.id),
          );
        }

        if (isFollowRoom && otherClients.length === 0) {
          const socketId = roomID.replace("follow@", "");
          io.to(socketId).emit("broadcast-unfollow");
        }
      }
    });

    socket.on("disconnect", () => {
      socket.removeAllListeners();
      socket.disconnect();
    });
  });
} catch (error) {
  console.error(error);
}
