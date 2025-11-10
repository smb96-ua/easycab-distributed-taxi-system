const express = require("express");
const axios = require("axios");
const bodyParser = require("body-parser");
const cors = require("cors");
require("dotenv").config({ path: "./api_key.env" });

const app = express();
const PORT = process.env.PORT || 3001;

// Estado inicial
let currentCity = process.env.DEFAULT_CITY || "Madrid";

app.use(cors()); 
app.use(bodyParser.json());

function logEvent(message) {
  const timestamp = new Date().toISOString();
  console.log(`[${timestamp}] ${message}`);
}

// Endpoint para obtener el estado del tráfico
app.get("/traffic-status", async (req, res) => {
  try {
    logEvent(`Consultando OpenWeather para la ciudad: ${currentCity}`);

    // Consultar la temperatura de la ciudad actual
    const weatherResponse = await axios.get(
      `https://api.openweathermap.org/data/2.5/weather?q=${currentCity}&appid=${process.env.OPENWEATHER_API_KEY}&units=metric`
    );

    const temperature = weatherResponse.data.main.temp;

    // Determinar el estado del tráfico (KO si < 0°C, OK en cualquier otro caso)
    const status = temperature < 0 ? "KO" : "OK";

    logEvent(
      `Estado del tráfico consultado para ${currentCity}: Temperatura=${temperature}°C, Estado=${status}`
    );

    res.json({
      city: currentCity,
      temperature,
      status,
    });
  } catch (error) {
    // Manejo de errores (conserva tu lógica actual)
    if (error.response) {
      logEvent(
        `Error de OpenWeather (${error.response.status}): ${JSON.stringify(
          error.response.data
        )}`
      );
      res.status(error.response.status).send(error.response.data);
    } else if (error.request) {
      logEvent("No se recibió respuesta de OpenWeather.");
      res.status(500).send("No se recibió respuesta de OpenWeather.");
    } else {
      logEvent(`Error al configurar la solicitud: ${error.message}`);
      res.status(500).send("Error al consultar el estado del tráfico.");
    }
  }
});

// Endpoint para cambiar la ciudad actual
app.put("/set-city", (req, res) => {
  const { city } = req.body;

  if (!city) {
    logEvent("Solicitud fallida: No se proporcionó una ciudad.");
    return res.status(400).send("La ciudad es requerida.");
  }

  logEvent(`Cambiando ciudad actual de ${currentCity} a ${city}`);
  currentCity = city;
  res.send(`Ciudad actualizada a: ${currentCity}`);
});

// Iniciar el servidor
app.listen(PORT, () => {
  logEvent(`Servidor EC_CTC corriendo en http://localhost:${PORT}`);
});

