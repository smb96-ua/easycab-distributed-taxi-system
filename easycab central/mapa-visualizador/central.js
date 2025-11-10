const express = require('express');
const axios = require('axios');
const { exec } = require('child_process');
const app = express();
const port = 3002;
const cors = require("cors");

app.use(cors());
app.use(express.static('public'));
app.use(express.json());

function logEvent(message) {
  const timestamp = new Date().toISOString();
  console.log(`[${timestamp}] ${message}`);
}

// Endpoint para obtener el estado del tráfico desde EC_CTC
app.get('/api/traffic-status', async (req, res) => {
  try {
    logEvent('Consultando estado del tráfico desde EC_CTC');
    const response = await axios.get('http://192.168.108.205:3001/traffic-status');
    logEvent(`Datos recibidos de EC_CTC: ${JSON.stringify(response.data)}`);

    // Si la temperatura está por debajo de 0, “pausamos” el contenedor central.
    if (response.data.status === 'KO') {
      logEvent('Temperatura < 0°C. Pausando contenedor "central".');
      exec('docker pause central', (err, stdout, stderr) => {
        if (err) {
          console.error('Error al pausar el contenedor:', err);
        } else {
          console.log('Contenedor "central" pausado:', stdout);
        }
      });
    } else {
      // Si la temperatura vuelve a estar >= 0, “reanudamos” el contenedor central
      logEvent('Temperatura >= 0°C. Reanudando contenedor "central" (si estaba pausado).');
      exec('docker unpause central', (err, stdout, stderr) => {
        if (err) {
          console.error('Error al reanudar el contenedor:', err);
        } else {
          console.log('Contenedor "central" reanudado:', stdout);
        }
      });
    }

    res.json(response.data);
  } catch (error) {
    logEvent(`Error al consultar EC_CTC: ${error.message}`);
    res.status(500).send('Error al consultar EC_CTC');
  }
});

// Endpoint para cambiar la ciudad en EC_CTC
app.put('/api/set-city', async (req, res) => {
  const { city } = req.body;

  if (!city) {
    logEvent('Solicitud fallida: No se proporcionó una ciudad.');
    return res.status(400).send('La ciudad es requerida.');
  }

  try {
    logEvent(`Cambiando ciudad en EC_CTC a ${city}`);
    await axios.put('http://192.168.108.205:3001/set-city', { city });
    res.send(`Ciudad actualizada a: ${city}`);
  } catch (error) {
    logEvent(`Error al cambiar ciudad en EC_CTC: ${error.message}`);
    res.status(500).send('Error al cambiar la ciudad en EC_CTC');
  }
});

app.listen(port, () => {
  logEvent(`Servidor central corriendo en http://192.168.108.205:${port}`);
});
