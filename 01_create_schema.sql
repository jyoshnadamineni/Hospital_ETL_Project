CREATE DATABASE IF NOT EXISTS hospital_dw;
USE hospital_dw;

CREATE TABLE IF NOT EXISTS dim_branch (
  branch_id VARCHAR(100) PRIMARY KEY,
  location VARCHAR(255),
  source_file VARCHAR(100) DEFAULT 'branches.csv'
);

CREATE TABLE IF NOT EXISTS dim_doctor (
  doctor_id VARCHAR(100) PRIMARY KEY,
  doctor_name VARCHAR(255),
  specialization VARCHAR(255),
  qualification VARCHAR(255),
  practicing_branch VARCHAR(255)
);

CREATE TABLE IF NOT EXISTS dim_patient (
  patient_id VARCHAR(100) PRIMARY KEY,
  registration_date DATE,
  first_consultation_date DATE,
  latest_consultation_date DATE,
  satisfaction_rating DECIMAL(8,2)
);

CREATE TABLE IF NOT EXISTS fact_appointment (
  serial_no BIGINT,
  case_id VARCHAR(100),
  patient_id VARCHAR(100),
  branch_id VARCHAR(100),
  consultation_date DATE,
  requested_doctor_id VARCHAR(100),
  consulted_doctor_id VARCHAR(100),
  diagnosis VARCHAR(500),
  followup_required VARCHAR(50),
  INDEX idx_appt_date (consultation_date),
  INDEX idx_appt_branch (branch_id)
);

CREATE TABLE IF NOT EXISTS fact_billing (
  claim_id VARCHAR(100),
  patient_id VARCHAR(100),
  case_id VARCHAR(100),
  branch_id VARCHAR(100),
  total_bill DECIMAL(14,2),
  amount_covered DECIMAL(14,2),
  out_of_pocket_expenses DECIMAL(14,2),
  insurance_provider VARCHAR(255),
  claim_status VARCHAR(100),
  INDEX idx_bill_branch (branch_id)
);

CREATE TABLE IF NOT EXISTS fact_surgery (
  case_id VARCHAR(100),
  patient_id VARCHAR(100),
  doctor_id VARCHAR(100),
  branch_id VARCHAR(100),
  surgery_date DATE,
  surgery_type VARCHAR(255),
  surgery_duration_hours DECIMAL(10,2),
  outcome VARCHAR(255)
);
