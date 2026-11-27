CREATE DATABASE IF NOT EXISTS social;
CREATE USER IF NOT EXISTS 'app'@'localhost' IDENTIFIED BY 'ChangeMe123';
GRANT ALL ON social.* TO 'app'@'localhost';
USE social;

CREATE TABLE IF NOT EXISTS users (
  id INT AUTO_INCREMENT PRIMARY KEY,
  name VARCHAR(50) NOT NULL
);
CREATE TABLE IF NOT EXISTS follows (
  follower_id INT, followee_id INT,
  PRIMARY KEY (follower_id, followee_id),
  INDEX (followee_id)
);
CREATE TABLE IF NOT EXISTS posts (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  user_id INT NOT NULL, body VARCHAR(500) NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  INDEX (user_id, created_at)
);
