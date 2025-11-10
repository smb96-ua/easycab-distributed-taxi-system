# Imagen base de Node.js
FROM node:16

# Directorio de trabajo
WORKDIR /app

# Copiar archivos del proyecto
COPY package*.json ./
COPY EC_Registry.js ./
COPY taxis_db.txt ./

# Instalar dependencias
RUN npm install

# Exponer el puerto del servidor
EXPOSE 3000

# Comando para iniciar el servidor
CMD ["node", "EC_Registry.js"]

