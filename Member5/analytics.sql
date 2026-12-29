SELECT date(appointment_datetime) AS day,clinic_id,city,booking_channel,count(*) AS appointments
FROM fact_appointments JOIN dim_clinics USING(clinic_id) GROUP BY 1,2,3,4;

SELECT clinic_id, count(*) AS booked,
round(100.0*avg(appointment_status='COMPLETED'),2) AS completed_pct,
round(100.0*avg(appointment_status IN ('CANCELLED','CANCELED')),2) AS cancelled_pct,
round(100.0*avg(appointment_status='NO_SHOW'),2) AS no_show_pct
FROM fact_appointments GROUP BY clinic_id;

SELECT substr(bill_date,1,7) AS month,clinic_id,round(sum(gross_amount),2) AS gross,
round(sum(discount_amount),2) AS discounts,round(sum(net_amount),2) AS net
FROM fact_billing JOIN fact_visits USING(visit_id) GROUP BY 1,2;

WITH payments AS (SELECT bill_id,round(sum(payment_amount),2) AS paid FROM fact_payments
WHERE payment_status='SUCCESS' GROUP BY bill_id)
SELECT bill_id,net_amount,coalesce(paid,0) AS received,round(net_amount-coalesce(paid,0),2) AS balance,
CASE WHEN coalesce(paid,0)=net_amount THEN 'PAID' WHEN coalesce(paid,0)>net_amount THEN 'OVERPAID'
WHEN coalesce(paid,0)=0 THEN 'UNPAID' ELSE 'PARTIAL' END AS state
FROM fact_billing LEFT JOIN payments USING(bill_id) ORDER BY bill_id;

SELECT patient_id,count(*) AS visits FROM fact_visits GROUP BY patient_id;

WITH a AS (SELECT clinic_id,count(*) AS booked FROM fact_appointments GROUP BY clinic_id),
v AS (SELECT clinic_id,count(*) AS visits FROM fact_visits GROUP BY clinic_id),
b AS (SELECT clinic_id,round(sum(net_amount),2) AS net FROM fact_billing JOIN fact_visits USING(visit_id) GROUP BY clinic_id)
SELECT clinic_id,city,coalesce(booked,0) AS booked,coalesce(visits,0) AS visits,coalesce(net,0) AS net
FROM dim_clinics LEFT JOIN a USING(clinic_id) LEFT JOIN v USING(clinic_id) LEFT JOIN b USING(clinic_id);
