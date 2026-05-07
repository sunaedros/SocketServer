package com.example.myserver;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class MyClass {
    private static final int DEFAULT_PORT = 9999;

    public static void main(String[] args) {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : DEFAULT_PORT;
        new BattleServer(port).start();
    }

    private static final class BattleServer {
        private final int port;
        private final ExecutorService clientPool = Executors.newCachedThreadPool();
        private PlayerSession waitingPlayer;
        private int nextRoomId = 1;

        private BattleServer(int port) {
            this.port = port;
        }

        private void start() {
            System.out.println("AircraftWar socket server listening on port " + port);
            try (ServerSocket serverSocket = new ServerSocket(port)) {
                while (true) {
                    PlayerSession session = new PlayerSession(serverSocket.accept(), this);
                    clientPool.execute(session);
                }
            } catch (IOException e) {
                System.err.println("Server stopped: " + e.getMessage());
            }
        }

        private synchronized void join(PlayerSession player) {
            if (waitingPlayer == null || !waitingPlayer.isConnected()) {
                waitingPlayer = player;
                player.setPlayerId(1);
                player.send(Json.message("waiting")
                        .field("playerId", player.getPlayerId())
                        .field("name", player.getPlayerName())
                        .build());
                return;
            }

            BattleRoom room = new BattleRoom(nextRoomId++, waitingPlayer, player);
            waitingPlayer = null;
            room.start();
        }
    }

    private static final class BattleRoom {
        private final int roomId;
        private final PlayerSession playerOne;
        private final PlayerSession playerTwo;

        private BattleRoom(int roomId, PlayerSession playerOne, PlayerSession playerTwo) {
            this.roomId = roomId;
            this.playerOne = playerOne;
            this.playerTwo = playerTwo;
            playerOne.setRoom(this);
            playerTwo.setRoom(this);
            playerOne.setPlayerId(1);
            playerTwo.setPlayerId(2);
        }

        private synchronized void start() {
            System.out.println("Room " + roomId + " started: "
                    + playerOne.getPlayerName() + " vs " + playerTwo.getPlayerName());
            playerOne.send(startMessage(playerOne, playerTwo));
            playerTwo.send(startMessage(playerTwo, playerOne));
            broadcastState();
        }

        private synchronized void updateScore(PlayerSession player, int score) {
            if (score <= player.getScore()) {
                System.out.println("Room " + roomId + " ignored score: " + player.getPlayerName()
                        + " incoming=" + score + " stored=" + player.getScore());
                return;
            }
            player.setScore(score);
            System.out.println("Room " + roomId + " score: " + player.getPlayerName()
                    + " incoming=" + score + " stored=" + player.getScore());
            broadcastState();
        }

        private synchronized void markDead(PlayerSession player, int score) {
            player.setScore(score);
            player.setAlive(false);
            System.out.println("Room " + roomId + " dead: " + player.getPlayerName()
                    + " incoming=" + score + " stored=" + player.getScore());
            if (!playerOne.isAlive() && !playerTwo.isAlive()) {
                broadcastGameOver();
            } else {
                broadcastState();
            }
        }

        private synchronized void disconnect(PlayerSession player) {
            player.setAlive(false);
            PlayerSession other = player == playerOne ? playerTwo : playerOne;
            if (other.isConnected()) {
                other.send(Json.message("error")
                        .field("message", player.getPlayerName() + " disconnected")
                        .build());
                broadcastState();
            }
        }

        private String startMessage(PlayerSession self, PlayerSession opponent) {
            return Json.message("start")
                    .field("roomId", roomId)
                    .field("playerId", self.getPlayerId())
                    .field("name", self.getPlayerName())
                    .field("opponentId", opponent.getPlayerId())
                    .field("opponentName", opponent.getPlayerName())
                    .build();
        }

        private void broadcastState() {
            String state = Json.message("state")
                    .field("roomId", roomId)
                    .field("p1Name", playerOne.getPlayerName())
                    .field("p1Score", playerOne.getScore())
                    .field("p1Alive", playerOne.isAlive())
                    .field("p2Name", playerTwo.getPlayerName())
                    .field("p2Score", playerTwo.getScore())
                    .field("p2Alive", playerTwo.isAlive())
                    .build();
            playerOne.send(state);
            playerTwo.send(state);
        }

        private void broadcastGameOver() {
            String result = Json.message("game_over")
                    .field("roomId", roomId)
                    .field("p1Name", playerOne.getPlayerName())
                    .field("p1Score", playerOne.getScore())
                    .field("p2Name", playerTwo.getPlayerName())
                    .field("p2Score", playerTwo.getScore())
                    .build();
            playerOne.send(result);
            playerTwo.send(result);
        }
    }

    private static final class PlayerSession implements Runnable {
        private final Socket socket;
        private final BattleServer server;
        private PrintWriter writer;
        private BattleRoom room;
        private String playerName = "Player";
        private int playerId;
        private int score;
        private boolean alive = true;
        private boolean roomNotified;
        private volatile boolean connected = true;

        private PlayerSession(Socket socket, BattleServer server) {
            this.socket = socket;
            this.server = server;
        }

        @Override
        public void run() {
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {
                writer = new PrintWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8), true);
                String line;
                while ((line = reader.readLine()) != null) {
                    handle(line);
                    if (!connected) {
                        break;
                    }
                }
            } catch (IOException e) {
                System.err.println("Client error: " + e.getMessage());
            } finally {
                close();
            }
        }

        private void handle(String line) {
            String type = Json.stringValue(line, "type");
            if ("join".equals(type)) {
                String requestedName = Json.stringValue(line, "name");
                playerName = requestedName.isEmpty() ? "Player" : requestedName;
                server.join(this);
            } else if ("score".equals(type) && room != null) {
                room.updateScore(this, Json.intValue(line, "score", score));
            } else if ("dead".equals(type) && room != null) {
                room.markDead(this, Json.intValue(line, "score", score));
            } else if ("bye".equals(type)) {
                connected = false;
            } else {
                send(Json.message("error").field("message", "Unsupported message: " + type).build());
            }
        }

        private synchronized void send(String message) {
            if (writer != null && connected) {
                writer.println(message);
            }
        }

        private synchronized void close() {
            if (socket.isClosed()) {
                return;
            }
            connected = false;
            if (!roomNotified && room != null) {
                roomNotified = true;
                room.disconnect(this);
            }
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }

        private boolean isConnected() {
            return connected && !socket.isClosed();
        }

        private String getPlayerName() {
            return playerName;
        }

        private int getPlayerId() {
            return playerId;
        }

        private void setPlayerId(int playerId) {
            this.playerId = playerId;
        }

        private void setRoom(BattleRoom room) {
            this.room = room;
        }

        private int getScore() {
            return score;
        }

        private void setScore(int score) {
            this.score = Math.max(this.score, score);
        }

        private boolean isAlive() {
            return alive;
        }

        private void setAlive(boolean alive) {
            this.alive = alive;
        }
    }

    private static final class Json {
        private final StringBuilder builder = new StringBuilder("{");
        private boolean needsComma;

        private static Json message(String type) {
            return new Json().field("type", type);
        }

        private Json field(String key, String value) {
            comma();
            builder.append('"').append(escape(key)).append("\":\"").append(escape(value)).append('"');
            return this;
        }

        private Json field(String key, int value) {
            comma();
            builder.append('"').append(escape(key)).append("\":").append(value);
            return this;
        }

        private Json field(String key, boolean value) {
            comma();
            builder.append('"').append(escape(key)).append("\":").append(value);
            return this;
        }

        private String build() {
            return builder.append('}').toString();
        }

        private void comma() {
            if (needsComma) {
                builder.append(',');
            }
            needsComma = true;
        }

        private static String stringValue(String json, String key) {
            int start = valueStart(json, key);
            if (start < 0) {
                return "";
            }
            if (start >= json.length() || json.charAt(start) != '"') {
                return "";
            }
            start++;
            StringBuilder value = new StringBuilder();
            boolean escaping = false;
            for (int i = start; i < json.length(); i++) {
                char ch = json.charAt(i);
                if (escaping) {
                    value.append(ch);
                    escaping = false;
                } else if (ch == '\\') {
                    escaping = true;
                } else if (ch == '"') {
                    return value.toString();
                } else {
                    value.append(ch);
                }
            }
            return value.toString();
        }

        private static int intValue(String json, String key, int defaultValue) {
            int start = valueStart(json, key);
            if (start < 0) {
                return defaultValue;
            }
            int end = start;
            while (end < json.length() && (Character.isDigit(json.charAt(end)) || json.charAt(end) == '-')) {
                end++;
            }
            try {
                return Integer.parseInt(json.substring(start, end));
            } catch (NumberFormatException e) {
                return defaultValue;
            }
        }

        private static String escape(String value) {
            return value.replace("\\", "\\\\").replace("\"", "\\\"");
        }

        private static int valueStart(String json, String key) {
            String pattern = "\"" + key + "\"";
            int searchFrom = 0;
            while (searchFrom < json.length()) {
                int start = json.indexOf(pattern, searchFrom);
                if (start < 0) {
                    return -1;
                }
                int colon = skipWhitespace(json, start + pattern.length());
                if (colon < json.length() && json.charAt(colon) == ':') {
                    return skipWhitespace(json, colon + 1);
                }
                searchFrom = start + pattern.length();
            }
            return -1;
        }

        private static int skipWhitespace(String json, int index) {
            while (index < json.length() && Character.isWhitespace(json.charAt(index))) {
                index++;
            }
            return index;
        }
    }
}
