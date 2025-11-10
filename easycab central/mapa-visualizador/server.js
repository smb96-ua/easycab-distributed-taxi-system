const express = require('express');
const path = require('path');
const fs = require('fs');
const app = express();
const port = 3000;

app.use(express.static('public'));

app.get('/api/mapa', (req, res) => {
  const filePath = path.join(__dirname, 'mapas', 'mapa_actual.json');

  fs.readFile(filePath, 'utf8', (err, data) => {
    if (err) {
      console.error('Error al leer el archivo JSON:', err);
      return res.status(500).send('Error al leer el archivo JSON');
    }

    // Verifica si el archivo está vacío antes de parsear
    if (!data) {
      console.error('El archivo JSON está vacío');
      return res.status(500).send('El archivo JSON está vacío o no es válido');
    }

    try {
      const jsonData = JSON.parse(data);
      res.json(jsonData);
    } catch (parseError) {
      console.error('Error al parsear el archivo JSON:', parseError);
      return res.status(500).send('Error al parsear el archivo JSON');
    }
  });
});

app.listen(port, () => {
  console.log(`Servidor corriendo en http://localhost:${port}`);
});
