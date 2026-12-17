# Every (collection_id, PatientID) pair in the IDC release. Used to check that
# no collection outside IDC_TO_GDC_PROJECTS has patients registered in GDC.
SELECT DISTINCT
  collection_id,
  PatientID
FROM
  `bigquery-public-data.idc_v26.dicom_all`
WHERE
  PatientID IS NOT NULL
