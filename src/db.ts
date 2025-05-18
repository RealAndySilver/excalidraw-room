import sqlite3 from "sqlite3";
import { open } from "sqlite";
import path from "path";

// Use a verbose sqlite3 driver for more detailed error messages during development
const sqlite3Verbose = sqlite3.verbose();

export async function openDb() {
  return open({
    filename: path.join(__dirname, "../sessions.db"), // Store the database file in the project root
    driver: sqlite3Verbose.Database,
  });
}

export async function initializeDb() {
  const db = await openDb();
  await db.exec(`
    CREATE TABLE IF NOT EXISTS sessions (
      id TEXT PRIMARY KEY,
      name TEXT NOT NULL,
      url TEXT NOT NULL,
      createdAt INTEGER,
      updatedAt INTEGER,
      description TEXT
    )
  `);
  await db.close();
}

// Initialize the database when this module is loaded
initializeDb().catch(console.error);
