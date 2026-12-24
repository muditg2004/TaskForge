package com.taskforge.management;

class InvalidRequest extends RuntimeException {
    InvalidRequest(String message) {
        super(message);
    }
}
