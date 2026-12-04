-- JTA / Atomikos 跨库分布式事务示例：初始化两个独立数据库
-- 执行方式：mysql -uroot -p < docs/init/init.sql

CREATE DATABASE IF NOT EXISTS bp_demo_m1 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;
CREATE DATABASE IF NOT EXISTS bp_demo_m2 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;

user MySQL;

CREATE USER 'bp_demo_m1'@'%' IDENTIFIED BY 'bp_demo_m1';
CREATE USER 'bp_demo_m2'@'%' IDENTIFIED BY 'bp_demo_m2';

GRANT all privileges ON bp_demo_m1.* TO 'bp_demo_m1'@'%';
GRANT all privileges ON bp_demo_m2.* TO 'bp_demo_m2'@'%';


USE bp_demo_m1;
CREATE TABLE IF NOT EXISTS T_M1 (
    ID   INT AUTO_INCREMENT PRIMARY KEY,
    NAME VARCHAR(20),
    AGE  INT
);

USE bp_demo_m2;
CREATE TABLE IF NOT EXISTS T_M2 (
    ID   INT AUTO_INCREMENT PRIMARY KEY,
    NAME VARCHAR(20),
    AGE  INT
);
