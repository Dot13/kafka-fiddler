module com.example.kafkabroker {
    requires javafx.controls;
    requires javafx.fxml;
            
                            
    opens com.example.kafkabroker to javafx.fxml;
    exports com.example.kafkabroker;
}