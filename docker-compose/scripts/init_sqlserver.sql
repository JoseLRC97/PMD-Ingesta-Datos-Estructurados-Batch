-- Inicializa la BD hospital con CDC y datos de ejemplo.
-- Es idempotente: se puede ejecutar varias veces sin duplicar nada.

IF DB_ID('hospital') IS NULL
    CREATE DATABASE hospital;
GO

USE hospital;
GO

-- CDC a nivel de base de datos
IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = 'hospital') = 0
    EXEC sys.sp_cdc_enable_db;
GO

IF OBJECT_ID('dbo.pacientes') IS NULL
    CREATE TABLE dbo.pacientes (
        paciente_id     INT PRIMARY KEY,
        nombre          NVARCHAR(100) NOT NULL,
        edad            INT NOT NULL,
        genero          CHAR(1) CHECK (genero IN ('M','F')),
        email           NVARCHAR(100) NOT NULL,
        historia_medica NVARCHAR(255)
    );
GO

-- CDC sobre la tabla
IF NOT EXISTS (
    SELECT 1 FROM cdc.change_tables ct
    JOIN sys.tables t ON ct.source_object_id = t.object_id
    WHERE t.name = 'pacientes'
)
    EXEC sys.sp_cdc_enable_table
        @source_schema = N'dbo',
        @source_name   = N'pacientes',
        @role_name     = NULL;
GO

IF NOT EXISTS (SELECT 1 FROM dbo.pacientes)
    INSERT INTO dbo.pacientes (paciente_id, nombre, edad, genero, email, historia_medica) VALUES
        (1, N'Juan Pérez',     45, 'M', N'juan.perez@example.com',     N'Hipertensión'),
        (2, N'María López',    52, 'F', N'maria.lopez@example.com',    N'Diabetes tipo 2'),
        (3, N'Carlos Ruiz',    38, 'M', N'carlos.ruiz@example.com',    N'Sin antecedentes'),
        (4, N'Ana Torres',     60, 'F', N'ana.torres@example.com',     N'Arritmias'),
        (5, N'Pedro Gómez',    70, 'M', N'pedro.gomez@example.com',    N'Cardiopatía'),
        (6, N'Laura Sánchez',  29, 'F', N'laura.sanchez@example.com',  N'Sin antecedentes'),
        (7, N'Miguel Ortega',  50, 'M', N'miguel.ortega@example.com',  N'Hipertensión y obesidad');
GO

IF OBJECT_ID('dbo.sensor_readings') IS NULL
    CREATE TABLE dbo.sensor_readings (
        reading_id        INT IDENTITY(1,1) PRIMARY KEY,
        paciente_id       INT NOT NULL,
        reading_timestamp DATETIME NOT NULL,
        ecg_signal        FLOAT NOT NULL,
        pulse_rate        INT NOT NULL
    );
GO

-- CDC sobre la tabla sensor_readings (antes del INSERT inicial para capturarlo)
IF NOT EXISTS (
    SELECT 1 FROM cdc.change_tables ct
    JOIN sys.tables t ON ct.source_object_id = t.object_id
    WHERE t.name = 'sensor_readings'
)
    EXEC sys.sp_cdc_enable_table
        @source_schema = N'dbo',
        @source_name   = N'sensor_readings',
        @role_name     = NULL;
GO

IF NOT EXISTS (SELECT 1 FROM dbo.sensor_readings)
    INSERT INTO dbo.sensor_readings
        (paciente_id, reading_timestamp, ecg_signal, pulse_rate) VALUES
        (101, '2026-12-05T17:03:25.820', 0.85,  72),
        (102, '2026-12-05T17:03:25.820', 0.90,  80),
        (103, '2026-12-05T17:03:25.820', 0.78,  65),
        (104, '2026-12-05T17:03:25.820', 0.88,  35),
        (105, '2026-12-05T17:03:25.820', 0.92,  38),
        (106, '2026-12-05T17:03:25.820', 0.95, 190),
        (107, '2026-12-05T17:03:25.820', 0.87, 200);
GO

-- Comprobación
SELECT COUNT(*) AS filas FROM dbo.pacientes;
SELECT COUNT(*) AS filas_sensor_readings FROM dbo.sensor_readings;
SELECT name, is_tracked_by_cdc FROM sys.tables
WHERE name IN ('pacientes', 'sensor_readings');
GO
