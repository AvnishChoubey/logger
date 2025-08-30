const express = require("express");
const {Server} = require("socket.io");
const fs = require("fs");
const http = require("http");
const path = require("path");

const app = express();
app.use(express.json());
app.use(express.urlencoded({extended: true}));

const server = http.createServer(app);
const io = new Server(server);

const logFilePath = path.join(__dirname, "sample.txt");
let filePosition = fs.statSync(logFilePath).size;

const readLastLines = (filePath, linesToRead) => {
    return new Promise((resolve, reject) => {
        const fileSize = fs.statSync(filePath).size;
        let position = fileSize;
        let lineCount = 0;
        let lastLines = [];
        let currentLine = '';

        const chunkSize = 1024; //1KB

        const readChunk = (fd) => {
            if(position <= 0)   // base condition
            {
                if(currentLine)
                {
                    lastLines.push(currentLine);
                }
                return resolve(lastLines.reverse().join('\n'));
            }

            const readSize = Math.min(chunkSize, position);
            const buffer = Buffer.alloc(readSize);
            position -= readSize;

            fs.read(fd, buffer, 0, readSize, position, (err, bytesRead) => {
                if(err) return reject(err);

                for(let i = bytesRead - 1; i >= 0; i--)
                {
                    const ch = String.fromCharCode(buffer[i]);
                    if(ch === '\n')
                    {
                        if(currentLine)
                        {
                            lineCount++;
                            lastLines.push(currentLine);
                            currentLine = '';
                            if(lineCount === linesToRead)
                            {
                                return resolve(lastLines.reverse().join('\n'));
                            }
                        }
                    }
                    else
                    {
                        currentLine = ch + currentLine;
                    }
                }
                readChunk(fd);
            });
        }

        fs.open(filePath,'r', (err, fd) => {
            if(err) return reject(err);
            readChunk(fd);
        });
    });
};


const watcher = () => {
    fs.watchFile(logFilePath, {interval: 1000}, (curr, prev) => {
        if(curr.size > prev.size) {
            const stream = fs.createReadStream(logFilePath, {start: filePosition, end: curr.size, encoding: "utf8"});
            let data = "";
            stream.on("data", (chunk) => {
                data += chunk;
            });
            stream.on("end", () => {
                const lines = data.split('\r\n');
                if(lines.length > 0)
                {
                    for(let client of clients)
                    {
                        client.emit("newLines", lines);
                    }
                }
            });
        }
    });
}

let clients = new Set();

io.on("connection", (socket) => {
    console.log("new client connected");
    clients.add(socket);

    readLastLines(logFilePath, 10).then((lastLines) => {
        socket.emit("lastLines", lastLines);
    }).catch((err) => {
        socket.emit("lastLines", err);
    });

    socket.on("disconnect", () => {
        console.log("client disconnected");
        clients.delete(socket);
    });
})

watcher();

app.get("/", (req,res) => {
    res.send("logger backend");
});

app.get("/log", (req, res) => {
    res.sendFile(path.join(__dirname, "index.html"));
});

server.listen(8000, () => {
    console.log("server is running on port 8000");
});