package com.jpmc.midascore.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import com.jpmc.midascore.entity.UserRecord;
import com.jpmc.midascore.repository.UserRepository;


public interface UserRepository extends JpaRepository<UserRecord, Long> {

    UserRecord findByName(String name);
}
