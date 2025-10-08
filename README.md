# zeromq-suzuki-kasami-algorithm

# Description
This project implements a communication and interprocess synchronization mechanism in a distributed system, inspired by the classical concept of a monitor (as introduced by Hoare and Brinch Hansen).

The mutual exclusion is achieved using the Suzuki–Kasami token-based distributed mutual exclusion algorithm, ensuring that only one process can enter the critical section at any given time.

# How to Run
To test the distributed monitor, you need to start 2 or 3 instances of the monitor.py program, each with a corresponding argument A, B, or C (the process identifier) `python monitor.py A`. For simplicity, the demonstration supports a maximum of 3 processes.
