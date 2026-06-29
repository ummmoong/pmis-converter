package com.kdn.pmisconverter.service;

import com.kdn.pmisconverter.mapper.Tag;
import com.kdn.pmisconverter.mapper.TagMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class ConverterDataService {
    @Autowired
    TagMapper tagMapper;

    public List<Tag> selectAllTags(List<String> plantCodes) {
        return tagMapper.getAllTags(plantCodes);
    }
}
