# Use an official Python runtime as a base image
FROM python:3.13-slim

RUN apt-get update && apt-get install -y --no-install-recommends git

# Set the working directory in the container
WORKDIR /app

# Copy the current directory contents into the container at /app
COPY ./requirements.txt /app/requirements.txt

# Install any needed packages specified in requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Copy the rest of the application
COPY . /app

# Make port 6637 available to the world outside this container
EXPOSE 6637

# Define environment variable
ENV MODULE_NAME="main"

# Run the application
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "6637"]
