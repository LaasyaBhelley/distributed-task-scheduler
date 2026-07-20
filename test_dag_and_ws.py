import unittest
import uuid
from uuid import UUID
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.models import Job
from app.schemas import JobCreate
from app.crud import create_job, detect_cycle, block_dependent_jobs


class TestDAGDependencies(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.engine = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False})
        cls.SessionLocal = sessionmaker(bind=cls.engine)
        Base.metadata.create_all(bind=cls.engine)

    def setUp(self):
        self.db = self.SessionLocal()

    def tearDown(self):
        self.db.query(Job).delete()
        self.db.commit()
        self.db.close()

    def test_single_job_creation(self):
        job_req = JobCreate(task_name="sleep", args={"seconds": 1})
        db_job = create_job(self.db, job_req)
        self.assertIsNotNone(db_job.id)
        self.assertEqual(db_job.status, "queued")

    def test_valid_dag_dependency(self):
        # Create Job A
        job_a = create_job(self.db, JobCreate(task_name="sleep", args={"seconds": 1}))
        # Create Job B depending on A
        job_b = create_job(self.db, JobCreate(task_name="sleep", args={"seconds": 1}, depends_on=[job_a.id]))
        self.assertEqual([UUID(str(x)) for x in job_b.depends_on], [job_a.id])
        self.assertEqual(job_b.status, "queued")

    def test_self_dependency_cycle_detection(self):
        dummy_id = uuid.uuid4()
        with self.assertRaises(ValueError) as ctx:
            create_job(self.db, JobCreate(task_name="sleep", depends_on=[dummy_id]))
        self.assertIn("does not exist", str(ctx.exception))

    def test_circular_dependency_detection(self):
        # Create Job A
        job_a = create_job(self.db, JobCreate(task_name="sleep"))
        # Create Job B depending on A
        job_b = create_job(self.db, JobCreate(task_name="sleep", depends_on=[job_a.id]))
        # Create Job C depending on B
        job_c = create_job(self.db, JobCreate(task_name="sleep", depends_on=[job_b.id]))

        # Try to make A depend on C (A -> C -> B -> A)
        cycle_detected = detect_cycle(self.db, job_a.id, [job_c.id])
        self.assertTrue(cycle_detected, "Should detect cycle A -> C -> B -> A")

    def test_dependency_failed_blocking(self):
        # Job A fails
        job_a = create_job(self.db, JobCreate(task_name="sleep"))
        job_a.status = "failed"
        self.db.commit()

        # Job B created with failed dependency A -> should be immediately blocked
        job_b = create_job(self.db, JobCreate(task_name="sleep", depends_on=[job_a.id]))
        self.assertEqual(job_b.status, "blocked")

    def test_cascading_blocking(self):
        # Job A queued, Job B depends on A, Job C depends on B
        job_a = create_job(self.db, JobCreate(task_name="sleep"))
        job_b = create_job(self.db, JobCreate(task_name="sleep", depends_on=[job_a.id]))
        job_c = create_job(self.db, JobCreate(task_name="sleep", depends_on=[job_b.id]))

        # A fails
        job_a.status = "dead_letter"
        self.db.commit()

        block_dependent_jobs(self.db)

        self.db.refresh(job_b)
        self.db.refresh(job_c)

        self.assertEqual(job_b.status, "blocked", "Job B should be blocked because A failed")
        self.assertEqual(job_c.status, "blocked", "Job C should be blocked because B was blocked")


if __name__ == "__main__":
    unittest.main()
