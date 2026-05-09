-- ============================================================================
-- 05_POSTGRES_SETUP.SQL
-- ============================================================================
-- Creates all tables in the diabetes_db database.
-- Run this script in pgAdmin or psql before running the Python pipeline.
--
-- Database: diabetes_db
-- ============================================================================

-- ============================================================================
-- DROP EXISTING TABLES (if they exist)
-- ============================================================================

DROP TABLE IF EXISTS ml_predictions;
DROP TABLE IF EXISTS lifestyle_summary_table;
DROP TABLE IF EXISTS clinical_markers_table;
DROP TABLE IF EXISTS smoking_risk_table;
DROP TABLE IF EXISTS bmi_risk_table;
DROP TABLE IF EXISTS age_risk_profile;
DROP TABLE IF EXISTS lifestyle_data;
DROP TABLE IF EXISTS survey_data;
DROP TABLE IF EXISTS clinical_data;

-- ============================================================================
-- TABLE: clinical_data
-- Clinical laboratory records
-- ============================================================================

CREATE TABLE clinical_data (
    id SERIAL PRIMARY KEY,
    age INTEGER NOT NULL,
    gender VARCHAR(10),
    bmi DECIMAL(5,2),
    hba1c DECIMAL(5,2),
    urea DECIMAL(6,2),
    creatinine DECIMAL(6,2),
    cholesterol DECIMAL(5,2),
    triglycerides DECIMAL(5,2),
    hdl DECIMAL(5,2),
    ldl DECIMAL(5,2),
    vldl DECIMAL(5,2),
    diagnosis VARCHAR(20),
    source VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================================
-- TABLE: survey_data
-- Population health survey records
-- ============================================================================

CREATE TABLE survey_data (
    id SERIAL PRIMARY KEY,
    age DECIMAL(5,1),
    gender VARCHAR(10),
    bmi DECIMAL(5,2),
    hba1c DECIMAL(5,2),
    blood_glucose_level INTEGER,
    hypertension INTEGER,
    heart_disease INTEGER,
    smoking_history VARCHAR(20),
    diagnosis VARCHAR(20),
    source VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================================
-- TABLE: lifestyle_data
-- Lifestyle factors dataset
-- ============================================================================

CREATE TABLE lifestyle_data (
    id SERIAL PRIMARY KEY,
    age INTEGER,
    gender VARCHAR(10),
    bmi DECIMAL(5,2),
    hba1c DECIMAL(5,2),
    blood_glucose_level INTEGER,
    physical_activity_min INTEGER,
    daily_steps INTEGER,
    dietary_score INTEGER,
    stress_level INTEGER,
    sleep_duration DECIMAL(4,2),
    family_history VARCHAR(10),
    smoking_history VARCHAR(20),
    diagnosis VARCHAR(20),
    occupation VARCHAR(50),
    source VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================================
-- TABLE: age_risk_profile
-- Age and gender based risk analysis
-- ============================================================================

CREATE TABLE age_risk_profile (
    id SERIAL PRIMARY KEY,
    age_group VARCHAR(20),
    gender VARCHAR(10),
    total_patients INTEGER,
    diabetic_count INTEGER,
    diabetic_pct DECIMAL(6,2),
    avg_hba1c DECIMAL(5,2),
    avg_bmi DECIMAL(5,2),
    avg_glucose DECIMAL(8,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================================
-- TABLE: bmi_risk_table
-- BMI category based risk analysis
-- ============================================================================

CREATE TABLE bmi_risk_table (
    id SERIAL PRIMARY KEY,
    bmi_category VARCHAR(20),
    total_patients INTEGER,
    diabetic_count INTEGER,
    diabetic_pct DECIMAL(6,2),
    avg_hba1c DECIMAL(5,2),
    avg_glucose DECIMAL(8,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================================
-- TABLE: smoking_risk_table
-- Smoking history based risk analysis
-- ============================================================================

CREATE TABLE smoking_risk_table (
    id SERIAL PRIMARY KEY,
    smoking_history VARCHAR(20),
    total_patients INTEGER,
    diabetic_count INTEGER,
    diabetic_pct DECIMAL(6,2),
    avg_hba1c DECIMAL(5,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================================
-- TABLE: clinical_markers_table
-- Clinical markers by diagnosis
-- ============================================================================

CREATE TABLE clinical_markers_table (
    id SERIAL PRIMARY KEY,
    diagnosis VARCHAR(20),
    total_patients INTEGER,
    avg_hba1c DECIMAL(5,2),
    avg_bmi DECIMAL(5,2),
    avg_urea DECIMAL(6,2),
    avg_chol DECIMAL(5,2),
    avg_tg DECIMAL(5,2),
    avg_hdl DECIMAL(5,2),
    avg_ldl DECIMAL(5,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================================
-- TABLE: lifestyle_summary_table
-- Lifestyle factors by diagnosis
-- ============================================================================

CREATE TABLE lifestyle_summary_table (
    id SERIAL PRIMARY KEY,
    diagnosis VARCHAR(20),
    total_patients INTEGER,
    avg_bmi DECIMAL(5,2),
    avg_hba1c DECIMAL(5,2),
    avg_activity_min DECIMAL(8,2),
    avg_daily_steps DECIMAL(10,2),
    avg_dietary_score DECIMAL(5,2),
    avg_stress DECIMAL(5,2),
    avg_sleep DECIMAL(5,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================================
-- TABLE: ml_predictions
-- Machine learning model predictions
-- ============================================================================

CREATE TABLE ml_predictions (
    id SERIAL PRIMARY KEY,
    age_group VARCHAR(20),
    gender VARCHAR(10),
    predicted_diabetic_pct DECIMAL(6,2),
    actual_diabetic_pct DECIMAL(6,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================================
-- INDEXES
-- ============================================================================

CREATE INDEX idx_survey_diagnosis ON survey_data(diagnosis);
CREATE INDEX idx_survey_age ON survey_data(age);
CREATE INDEX idx_clinical_diagnosis ON clinical_data(diagnosis);
CREATE INDEX idx_lifestyle_diagnosis ON lifestyle_data(diagnosis);
CREATE INDEX idx_age_risk_group ON age_risk_profile(age_group);
CREATE INDEX idx_bmi_category ON bmi_risk_table(bmi_category);
CREATE INDEX idx_smoking_history ON smoking_risk_table(smoking_history);
CREATE INDEX idx_ml_age_group ON ml_predictions(age_group);

-- ============================================================================
-- CONFIRMATION
-- ============================================================================

-- Verify tables were created
SELECT 
    table_name,
    (SELECT COUNT(*) FROM information_schema.columns WHERE table_name = t.table_name) as column_count
FROM information_schema.tables t
WHERE table_schema = 'public'
  AND table_type = 'BASE TABLE'
ORDER BY table_name;

-- Print success message
DO $$
BEGIN
    RAISE NOTICE 'PostgreSQL setup complete! All tables created successfully.';
END $$;
