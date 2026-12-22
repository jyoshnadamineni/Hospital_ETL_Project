USE hospital_dw;

-- 1. Daily patient visits
SELECT consultation_date, COUNT(*) AS patient_visits
FROM fact_appointment
WHERE consultation_date IS NOT NULL AND consultation_date <> '1900-01-01'
GROUP BY consultation_date
ORDER BY consultation_date;

-- 2. Total billed revenue and out-of-pocket amount
SELECT SUM(total_bill) AS total_billed,
       SUM(out_of_pocket_expenses) AS total_out_of_pocket
FROM fact_billing;

-- 3. Revenue by branch
SELECT branch_id, SUM(total_bill) AS total_billed
FROM fact_billing
GROUP BY branch_id
ORDER BY total_billed DESC;

-- 4. Most common diagnoses
SELECT diagnosis, COUNT(*) AS diagnosis_count
FROM fact_appointment
WHERE diagnosis IS NOT NULL AND diagnosis <> 'Unknown'
GROUP BY diagnosis
ORDER BY diagnosis_count DESC
LIMIT 10;

-- 5. Doctor-wise appointments
SELECT consulted_doctor_id, COUNT(*) AS appointment_count
FROM fact_appointment
GROUP BY consulted_doctor_id
ORDER BY appointment_count DESC;
