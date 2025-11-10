const fs = require('fs');
const express = require('express');
const https = require('https');
const app = express();

app.use(express.json());

// Ruta a la base de datos local (archivo JSON)
const dbPath = './taxis_db.json';

// Cargar o inicializar la base de datos
function loadDB() {
    if (fs.existsSync(dbPath)) {
        return JSON.parse(fs.readFileSync(dbPath, 'utf-8'));
    } else {
        return {};
    }
}

// Guardar la base de datos
function saveDB(data) {
    fs.writeFileSync(dbPath, JSON.stringify(data, null, 2));
}

// === API REST ===

// POST: Registrar un taxi
app.post('/taxis', (req, res) => {
    const { id } = req.body;

    if (!id) {
        return res.status(400).send({ error: 'ID del taxi es obligatorio.' });
    }

    let taxis = loadDB();
    if (taxis[id]) {
        return res.status(409).send({ error: 'Taxi ya registrado.' });
    }

    taxis[id] = { status: 'REGISTRADO' };
    saveDB(taxis);
    res.status(201).send({ message: `Taxi ${id} registrado con éxito.` });
});

// DELETE: Dar de baja un taxi
app.delete('/taxis/:id', (req, res) => {
    const taxiId = req.params.id;
    let taxis = loadDB();

    if (!taxis[taxiId]) {
        return res.status(404).send({ error: 'Taxi no encontrado.' });
    }

    delete taxis[taxiId];
    saveDB(taxis);
    res.status(200).send({ message: `Taxi ${taxiId} eliminado con éxito.` });
});

// GET: Consultar si un taxi está registrado
app.get('/taxis/:id', (req, res) => {
    const taxiId = req.params.id;
    let taxis = loadDB();

    if (taxis[taxiId]) {
        return res.status(200).send({ id: taxiId, status: 'REGISTRADO' });
    } else {
        return res.status(404).send({ error: 'Taxi no registrado.' });
    }
});

// === Configuración de HTTPS ===

// Opciones del servidor HTTPS
const options = {
    key: fs.readFileSync('./server_key.pem'),       // Clave privada del servidor
    cert: fs.readFileSync('./server_cert.pem'),     // Certificado del servidor
    ca: [fs.readFileSync('./server_cert.pem')],     // Certificado autofirmado
    requestCert: true,
    rejectUnauthorized: false,                       // Aceptar solo clientes con el certificado correcto
};


// Middleware para validar certificados de cliente
app.use((req, res, next) => {
    if (req.client.authorized) {
        return next();
    } else {
        return res.status(401).send({ error: 'Certificado no autorizado.' });
    }
});


// Iniciar el servidor HTTPS
https.createServer(options, app).listen(4000, '0.0.0.0', () => {
    console.log('Servidor EC_Registry escuchando en https://ec_registry:4000');
});

