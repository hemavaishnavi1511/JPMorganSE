package com.jpmc.midascore;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;
import com.jpmc.midascore.entity.UserRecord;
import com.jpmc.midascore.repository.TransactionRecordRepository;
import com.jpmc.midascore.foundation.Transaction;
import com.jpmc.midascore.repository.UserRepository;

@Service
public class TransactionListener {

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private TransactionRecordRepository transactionRecordRepository;

    @Autowired
    private RestTemplate restTemplate;

    @KafkaListener(topics = "${general.kafka-topic}")
    public void listen(Transaction txn) {
        UserRecord sender = userRepository.findById(txn.getSenderId()).orElse(null);
        UserRecord recipient = userRepository.findById(txn.getRecipientId()).orElse(null);

        if (sender == null || recipient == null || sender.getBalance() < txn.getAmount()) {
            return;
        }

        // Call the Incentive API
        String apiUrl = "http://localhost:8080/incentive";
        Incentive incentive = restTemplate.postForObject(apiUrl, txn, Incentive.class);
        int incentiveAmount = (incentive != null && incentive.getAmount() != null) ? incentive.getAmount() : 0;

        sender.setBalance(sender.getBalance() - txn.getAmount());
        recipient.setBalance(recipient.getBalance() + txn.getAmount() + incentiveAmount);

        userRepository.save(sender);
        userRepository.save(recipient);

        // If your TransactionRecord supports an incentive field, add it here
        TransactionRecord record = new TransactionRecord(sender, recipient, txn.getAmount());
        transactionRecordRepository.save(record);
    }
}
